//! Tests of `ants task` and `ants board` end to end on a server that enforces permissions: the keeper served with the
//! keeper's own credentials, the commands run with a human's real credentials (a board written by compare-and-set,
//! changes asked on `ants.taskadm.<human>.person`, the three buckets read), each refusal said as what to do, an ant's
//! credentials reading but changing nothing, a board paused and resumed by a human with an ant's start refused
//! meanwhile, a task an ant creates from an untrusted thread waiting in triage until the lead accepts it, and a task's
//! trail flag set by `create --no-trail`, changed by `update` and shown; a board's channel named, its team's ants added
//! to it, and cleared. The named human supplies input with the observed wait revision, and the task's history records
//! the real supplier and changes to its labeled references; a dependency on a task of another board is added and removed
//! after creation, each task showing it.

use crate::channel::ManageIo;
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::tasks::keeper;
use ants_proto::{
    AntIdentity, IDENTITIES_BUCKET, Requester, Role, TaskChange, TaskDraft, TaskOp, TaskOutcome, TaskRefusal,
    TaskRequest, UserId,
};
use async_nats::jetstream;
use chrono::Utc;
use clap::Parser as _;

use crate::cli::{Cli, Command};
use crate::cmd::board::{BoardCommand, exec as board};
use crate::cmd::task::{TaskCommand, exec as task};
use crate::cmd::team::{TeamCommand, run as team};
use crate::connection::Nats;
use crate::test_support::Server;

fn p(id: &str) -> UserId {
    id.parse().unwrap()
}

fn parse(args: &str) -> Command {
    let words = shell_words(args);
    let cli = Cli::try_parse_from(std::iter::once("ants".to_owned()).chain(words)).unwrap();
    cli.command.unwrap()
}

/// `args` split on spaces, a part in single quotes kept whole.
fn shell_words(args: &str) -> Vec<String> {
    let mut words = Vec::new();
    for (i, part) in args.split('\'').enumerate() {
        if i % 2 == 1 {
            words.push(part.to_owned());
        } else {
            words.extend(part.split_whitespace().map(str::to_owned));
        }
    }
    words
}

fn task_command(args: &str) -> TaskCommand {
    let Command::Task(command) = parse(&format!("task {args}")) else { panic!("{args}") };
    command
}

fn board_command(args: &str) -> BoardCommand {
    let Command::Board(command) = parse(&format!("board {args}")) else { panic!("{args}") };
    command
}

/// What `ants task ARGS` prints, joined, or why it failed.
async fn run_task(nats: &Nats<'_>, args: &str) -> Result<String, String> {
    Box::pin(task(nats, task_command(args))).await.map(|lines| lines.join("\n")).map_err(|e| format!("{e:#}"))
}

async fn run_board(nats: &Nats<'_>, args: &str) -> Result<String, String> {
    Box::pin(board(nats, board_command(args))).await.map(|lines| lines.join("\n")).map_err(|e| format!("{e:#}"))
}

#[test]
fn result_commands_parse_handoffs_holds_resumption_and_abandonment() {
    let pr = "https://hub.example/quang/ants#7";
    assert!(
        matches!(task_command(&format!("handoff sq-a sq-b --pr {pr}")), TaskCommand::Handoff { target, pr: Some(url), .. } if target == "sq-b".parse().unwrap() && url == pr)
    );
    assert!(
        matches!(task_command("hold sq-a --reason 'after parent' --until 2026-12-21T12:00:00Z"), TaskCommand::Hold { reason, .. } if reason == "after parent")
    );
    assert!(matches!(task_command("resume sq-a"), TaskCommand::Resume { pr: None, .. }));
    assert!(
        matches!(task_command("abandon sq-a --reason 'explicitly abandoned'"), TaskCommand::Abandon { reason, .. } if reason == "explicitly abandoned")
    );
}

async fn milestone(nats: &Nats<'_>, args: &str) -> Result<String, String> {
    let Command::Milestone(command) = parse(&format!("milestone {args}")) else { panic!("{args}") };
    Box::pin(crate::cmd::milestone::exec(nats, command, |_| None))
        .await
        .map(|lines| lines.join("\n"))
        .map_err(|e| format!("{e:#}"))
}

/// The id a `created …` line names.
fn created(line: &str) -> String {
    line.strip_prefix("created ").unwrap().split(' ').next().unwrap().to_owned()
}

/// Keep the hub's identities and team directory, with an identity record for each of `ants`.
async fn identities(js: &jetstream::Context, ants: &[&str]) {
    ants_daemon::hub::create_identities(js).await.unwrap();
    ants_daemon::hub::ensure_bucket(js, ants_daemon::hub::Object::Teams).await.unwrap();
    let kv = DirectKv::whole(js, None, IDENTITIES_BUCKET).await.unwrap();
    for ant in ants {
        let record = AntIdentity::new(p(ant), format!("{ant}-id"), Utc::now());
        kv.put(ant, serde_json::to_vec(&record).unwrap()).await.unwrap();
    }
}

#[tokio::test]
async fn a_human_runs_a_board_and_its_tasks_through_the_keeper_of_the_signer() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let js = nats.connect("test").await.unwrap().1;
    identities(&js, &["zelda", "dev-a"]).await;
    let squid = TeamCommand::Create {
        team: p("squid"),
        lead: Some(p("zelda")),
        members: vec![p("dev-a")],
        owner: None,
        description: None,
    };
    Box::pin(team(&nats, squid)).await.unwrap();
    let (client, keeper_js) = server.keeper().await;
    let signer = tokio::spawn(ants_daemon::tasks::keeper::serve(client, keeper_js, None, None));

    // A board first: the keeper refuses a task of none, saying how to make it.
    let refused = run_task(&nats, "create 'Port the button' --board sq").await.unwrap_err();
    assert!(refused.contains("`ants board create sq --title TITLE --team TEAM`"), "{refused}");
    let no_team = run_board(&nats, "create sq --title 'Solid squid' --team crew").await.unwrap_err();
    assert!(no_team.starts_with("no team crew: `ants team list`"), "{no_team}");
    let no_human = run_board(&nats, "create sq --title 'Solid squid' --team squid --owner dev-a").await.unwrap_err();
    assert!(no_human.starts_with("no human dev-a on the bus"), "{no_human}");
    let made = run_board(&nats, "create sq --title 'Solid squid' --team squid").await.unwrap();
    assert_eq!(made, "created board sq: Solid squid; team squid, owner alice");
    let again = run_board(&nats, "create sq --title Other --team squid").await.unwrap_err();
    assert!(again.starts_with("a board sq exists already"), "{again}");
    let set = run_board(&nats, "set sq --description 'the port to Solid'").await.unwrap();
    assert_eq!(set, "board sq: Solid squid; team squid, owner alice");
    board_channel(&nats, &js).await;

    // Tasks, each change asked of the keeper as alice.
    let button = run_task(&nats, "create 'Port the button' --board sq -p 1 --assign dev-a --area ui").await.unwrap();
    assert!(button.ends_with("[open] P1 dev-a: Port the button"), "{button}");
    let button = created(&button);
    let ship = created(&run_task(&nats, &format!("create 'Ship it' --board sq --blocked-by {button}")).await.unwrap());
    let child = run_task(&nats, &format!("create 'Style it' --parent {button} --kind bug")).await.unwrap();
    let child = created(&child);
    assert_eq!(child, format!("{button}.1"));
    let unknown = run_task(&nats, &format!("assign {ship} dev-z")).await.unwrap_err();
    assert!(unknown.contains("no ant dev-z on the bus; correct it and ask again"), "{unknown}");

    let ready = run_task(&nats, "ready").await.unwrap();
    let ready: Vec<&str> = ready.lines().skip(1).map(|l| l.split(' ').next().unwrap()).collect();
    assert_eq!(ready, [child.as_str()], "the parent waits for its child, its blocker for it");
    let why = run_task(&nats, &format!("why {ship}")).await.unwrap();
    assert_eq!(why, format!("{ship} is not ready:\n  {button} blocks it (open)"));
    let why = run_task(&nats, &format!("why {button} --json")).await.unwrap();
    let why: serde_json::Value = serde_json::from_str(&why).unwrap();
    assert_eq!((why["ready"].as_bool(), why["reasons"][0]["reason"].as_str()), (Some(false), Some("open_child")));

    assert!(run_task(&nats, &format!("assign {ship} @squid")).await.unwrap().ends_with("team squid: Ship it"));
    assert!(run_task(&nats, &format!("assign {ship} --no-assignee")).await.unwrap().contains("unassigned"));
    assert!(run_task(&nats, &format!("defer {child} 2h")).await.unwrap().contains("[deferred]"));
    assert_eq!(run_task(&nats, "ready").await.unwrap(), "no ready tasks");
    assert!(run_task(&nats, &format!("undefer {child}")).await.unwrap().contains("[open]"));
    run_task(&nats, &format!("close {child} --reason styled")).await.unwrap();
    let wrong = run_task(&nats, &format!("close {child} --reason again")).await.unwrap_err();
    assert!(wrong.contains("reopen it first") && wrong.contains(&format!("`ants task show {child}`")), "{wrong}");
    run_task(&nats, &format!("close {button} --failed --reason 'not needed'")).await.unwrap();
    let ready = run_task(&nats, "ready --board sq --unassigned").await.unwrap();
    assert!(ready.lines().nth(1).unwrap().starts_with(&format!("{ship} ")), "a failed blocker blocks nothing: {ready}");
    assert!(run_task(&nats, &format!("reopen {button} --reason 'needed after all'")).await.unwrap().contains("[open]"));

    let history = run_task(&nats, &format!("history {button}")).await.unwrap();
    let changes: Vec<&str> = history.lines().map(|l| l.split(": ").nth(1).unwrap()).collect();
    assert_eq!(changes, ["created", "closed failed", "reopened"], "{history}");
    let shown = run_task(&nats, &format!("show {button} --json")).await.unwrap();
    let shown: serde_json::Value = serde_json::from_str(&shown).unwrap();
    assert_eq!((shown["task"]["state"].as_str(), shown["task"]["area"].as_str()), (Some("open"), Some("ui")));
    let shown = run_task(&nats, &format!("show {button}")).await.unwrap();
    assert!(shown.contains(&format!("  children: {child} (done)")), "{shown}");
    let listed = run_task(&nats, "list").await.unwrap();
    assert_eq!(listed.lines().count(), 3, "the header, the button and ship; the child is closed: {listed}");
    assert_eq!(run_task(&nats, "list --all --json").await.unwrap().lines().count(), 3);
    let done = run_task(&nats, "list --state done").await.unwrap();
    assert!(done.lines().nth(1).unwrap().starts_with(&format!("{child} ")), "{done}");
    assert_eq!(run_task(&nats, "list --assignee zelda").await.unwrap(), "no tasks");

    let docs = run_task(&nats, "create 'Write the docs' --board sq --area docs --assign @squid").await.unwrap();
    let docs = created(&docs);
    let listed = run_board(&nats, "list").await.unwrap();
    let row: Vec<&str> = listed.lines().nth(1).unwrap().split_whitespace().collect();
    assert_eq!(row, ["sq", "Solid", "squid", "squid", "alice", "-", "3", "2", "-"], "{listed}");
    let shown = run_board(&nats, "show sq").await.unwrap();
    assert!(shown.contains("  zelda ★ lead: idle\n  dev-a: idle; 1 ready assigned"), "{shown}");
    assert!(
        shown.contains(&format!("unassigned ready:\n  {docs}  P2  docs (team squid)  Write the docs\nstalled: none")),
        "{shown}"
    );
    assert!(
        shown.contains("idle members: zelda, dev-a\nblockers:\n  [unserved worker] "),
        "no daemon serves dev-a on this bus: {shown}"
    );
    let absent = run_board(&nats, "show xx").await.unwrap_err();
    assert!(absent.starts_with("no board xx: `ants board list`"), "{absent}");

    let ant = server.creds_as(&p("dev-a"), Role::Ant);
    let as_ant = Nats::new(&server.url, Some(&ant), None, None).unwrap();
    ant_credentials_read_but_do_not_write(&as_ant, &docs, &ship).await;
    references_with_human_credentials(&nats, &ship).await;
    dependencies_with_human_credentials(&nats).await;
    supply_input_with_human_credentials(&nats, &as_ant).await;
    signer.abort();
}

/// A board's channel has to exist; naming it adds the ants under the board's team, those not members yet, and
/// `--no-channel` clears it.
async fn board_channel(nats: &Nats<'_>, js: &jetstream::Context) {
    let missing = run_board(nats, "set sq --channel ops").await.unwrap_err();
    assert!(missing.starts_with("no channel #ops: `ants channel list`"), "{missing}");
    let ops = crate::channel::Change { add: vec![p("alice"), p("dev-a")], ..Default::default() };
    crate::channel::Manage::Create(ops).run(js, &nats.me, None, &"ops".parse().unwrap()).await.unwrap();
    let set = run_board(nats, "set sq --channel ops").await.unwrap();
    let added = "added to #ops, the board's channel: zelda";
    assert_eq!(set, format!("board sq: Solid squid; team squid, owner alice, channel #ops\n{added}"));
    let entry = crate::channel::get(&crate::channel::open(js).await.unwrap(), &"ops".parse().unwrap()).await.unwrap();
    assert_eq!(entry.unwrap().members, [p("alice"), p("dev-a"), p("zelda")]);
    let listed = run_board(nats, "list").await.unwrap();
    assert!(listed.lines().nth(1).unwrap().split_whitespace().nth(5) == Some("#ops"), "{listed}");
    assert!(run_board(nats, "show sq").await.unwrap().contains("; tasks' threads start in #ops\n"));
    let cleared = run_board(nats, "set sq --no-channel").await.unwrap();
    assert_eq!(cleared, "board sq: Solid squid; team squid, owner alice");
}

async fn ant_credentials_read_but_do_not_write(as_ant: &Nats<'_>, docs: &str, ship: &str) {
    assert!(run_task(as_ant, "ready").await.unwrap().contains(docs));
    assert!(run_board(as_ant, "show sq").await.unwrap().starts_with("board sq: Solid squid"));
    let refused = run_task(as_ant, &format!("close {ship} --reason mine")).await.unwrap_err();
    assert!(refused.starts_with("changing tasks with `ants task` needs a human's credentials"), "{refused}");
    assert!(refused.contains("MCP tools `task`, `task_wait`, `task_done` and `task_release`"), "{refused}");
    let refused = run_board(as_ant, "set sq --title Mine").await.unwrap_err();
    assert!(refused.starts_with("writing a board needs a human's credentials"), "{refused}");
}

async fn references_with_human_credentials(nats: &Nats<'_>, id: &str) {
    let url = "https://docs.example.com/design#workflow";
    run_task(nats, &format!("add-reference {id} 'Design draft' {url}")).await.unwrap();
    let shown = run_task(nats, &format!("show {id}")).await.unwrap();
    assert!(shown.contains(&format!("  reference: Design draft: {url}")), "{shown}");
    let json: serde_json::Value =
        serde_json::from_str(&run_task(nats, &format!("show {id} --json")).await.unwrap()).unwrap();
    assert_eq!(json["task"]["links"], serde_json::json!([{"kind": "reference", "label": "Design draft", "url": url}]));
    assert!(json["task"]["attempt"].is_null());

    run_task(nats, &format!("remove-reference {id} {url}")).await.unwrap();
    let shown = run_task(nats, &format!("show {id}")).await.unwrap();
    assert!(!shown.contains(url), "{shown}");
    let history = run_task(nats, &format!("history {id}")).await.unwrap();
    assert!(history.contains(&format!("alice: linked reference Design draft: {url}")), "{history}");
    assert!(history.contains(&format!("alice: removed link {url}")), "{history}");
}

/// A dependency on a task of another board is added and removed after creation, and each side shows it.
async fn dependencies_with_human_credentials(nats: &Nats<'_>) {
    run_board(nats, "create ot --title Other --team squid").await.unwrap();
    let work = created(&run_task(nats, "create 'Build the API' --board ot").await.unwrap());
    let uses = created(&run_task(nats, "create 'Use the API' --board sq").await.unwrap());
    let info = created(&run_task(nats, "create 'Read the notes' --board ot").await.unwrap());

    run_task(nats, &format!("add-dependency {uses} {work}")).await.unwrap();
    run_task(nats, &format!("add-dependency {uses} {info} --kind related")).await.unwrap();
    let twice = run_task(nats, &format!("add-dependency {uses} {work}")).await.unwrap_err();
    assert!(twice.contains(&format!("depends on {work} already")), "{twice}");
    let why = run_task(nats, &format!("why {uses}")).await.unwrap();
    assert_eq!(why, format!("{uses} is not ready:\n  {work} blocks it (open)"));
    let shown = run_task(nats, &format!("show {uses}")).await.unwrap();
    assert!(shown.contains(&format!("  blocked by: {work} (open)")), "{shown}");
    assert!(shown.contains(&format!("  related: {info} (open)")), "{shown}");
    let shown = run_task(nats, &format!("show {work}")).await.unwrap();
    assert!(shown.contains(&format!("  blocks: {uses} (open)")), "the board of the one waiting differs: {shown}");
    let shown = run_task(nats, &format!("show {info}")).await.unwrap();
    assert!(shown.contains(&format!("  related by: {uses} (open)")), "{shown}");
    let json: serde_json::Value =
        serde_json::from_str(&run_task(nats, &format!("show {work} --json")).await.unwrap()).unwrap();
    assert_eq!(json["blocks"], serde_json::json!([uses]));
    let cycle = run_task(nats, &format!("add-dependency {work} {uses}")).await.unwrap_err();
    assert!(cycle.contains("cycle"), "{cycle}");

    run_task(nats, &format!("close {work} --reason built")).await.unwrap();
    let ready = run_task(nats, &format!("why {uses}")).await.unwrap();
    let (ready_line, rank) = ready.split_once('\n').expect("is ready, then where it ranks");
    assert!(ready_line.ends_with("is ready") && rank.starts_with("  due: "), "{ready}");
    run_task(nats, &format!("remove-dependency {uses} {work}")).await.unwrap();
    run_task(nats, &format!("remove-dependency {uses} {info} --kind related")).await.unwrap();
    let gone = run_task(nats, &format!("remove-dependency {uses} {work}")).await.unwrap_err();
    assert!(gone.contains("no such dependency"), "{gone}");
    let shown = run_task(nats, &format!("show {work}")).await.unwrap();
    assert!(!shown.contains("blocks:"), "{shown}");
    let history = run_task(nats, &format!("history {uses}")).await.unwrap();
    assert!(
        history.contains("alice: dependency added: blocks") && history.contains("alice: dependency removed: related"),
        "{history}"
    );
}

async fn supply_input_with_human_credentials(nats: &Nats<'_>, as_ant: &Nats<'_>) {
    let waiting = created(&run_task(nats, "create 'Use the SVG' --board sq --assign dev-a").await.unwrap());
    let (client, js) = as_ant.connect("test").await.unwrap();
    let ask = keeper::Asker::signer(client);
    let change = |change, fence| {
        let mut request =
            TaskRequest::new(&Requester::Ant(p("dev-a")), TaskOp::Change { task: waiting.parse().unwrap(), change });
        request.fence = fence;
        request
    };
    let start = TaskChange::AttemptStarted {
        ant: p("dev-a"),
        thread: ants_proto::ThreadId::generate(),
        machine: "mac".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let Some(TaskOutcome::Applied { last: fence, .. }) = ask.ask(&change(start, None)).await.unwrap() else {
        panic!("start the attempt")
    };
    let wait = ants_proto::WaitSpec {
        review_target: None,
        kind: ants_proto::WaitKind::Input,
        on: Some("alice".to_owned()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let Some(TaskOutcome::Applied { last: revision, .. }) =
        ask.ask(&change(TaskChange::WaitSet { wait }, Some(fence))).await.unwrap()
    else {
        panic!("park the attempt")
    };
    let stale = run_task(nats, &format!("supply-input {waiting} 'wrong' --wait-revision {fence}")).await.unwrap_err();
    assert!(stale.contains("input wait changed since it was read"), "{stale}");
    let command = format!("supply-input {waiting} --wait-revision {revision} 'assets/the icon.svg'");
    assert!(run_task(nats, &command).await.unwrap().contains("attempt resumes on the task thread"));
    let history = run_task(nats, &format!("history {waiting}")).await.unwrap();
    assert!(
        history.contains(&format!("alice (attempt {fence}): input supplied: \"assets/the icon.svg\"")),
        "{history}"
    );

    let shown = run_task(nats, &format!("show {waiting} --json")).await.unwrap();
    let shown: serde_json::Value = serde_json::from_str(&shown).unwrap();
    assert_eq!(shown["task"]["state"], "active");
    assert_eq!(shown["resume"]["state"], "unknown");
    let (_, human_js) = nats.connect("test").await.unwrap();
    ants_daemon::bus::ensure_colony(&human_js, ants_proto::COLONY_TTL).await.unwrap();
    let colony = js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    let mut entry = ants_test_support::colony_entry("dev-a", "mac");
    entry.wake_telemetry = Some(ants_proto::WakeTelemetry {
        version: 1,
        truncated: false,
        queue: None,
        wakes: vec![ants_proto::WakeRecord {
            task: waiting.parse().unwrap(),
            fence,
            wake_id: format!("task:{waiting}:{fence}:input:{revision}"),
            queued_at: Some(Utc::now()),
            delivered_at: None,
            admitted_at: None,
            started_at: None,
            reconcile_attempts: 0,
            capacity_hold: None,
            reconciled_at: None,
        }],
    });
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let listed = run_task(nats, "list --board sq --state active --json").await.unwrap();
    let row = listed
        .lines()
        .find_map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            (value["task"]["id"] == waiting).then_some(value)
        })
        .unwrap();
    assert_eq!(row["task"]["state"], "active");
    assert_eq!(row["resume"]["state"], "queued");
    assert_eq!(row["resume"]["attempt_fence"], fence);
    let board = run_board(nats, "show sq").await.unwrap();
    assert!(board.contains("resume queued for"), "{board}");

    let wake = &mut entry.wake_telemetry.as_mut().unwrap().wakes[0];
    wake.delivered_at = Some(Utc::now());
    wake.capacity_hold = Some(ants_proto::WakeCapacityHold::WatchedBackground);
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let shown = run_task(nats, &format!("show {waiting} --json")).await.unwrap();
    let shown: serde_json::Value = serde_json::from_str(&shown).unwrap();
    assert_eq!(shown["resume"]["state"], "delivered");
    assert_eq!(shown["resume"]["capacity_hold"], "watched_background");
    let board = run_board(nats, "show sq").await.unwrap();
    assert!(board.contains("held for watched background work"), "{board}");

    entry.wake_telemetry.as_mut().unwrap().wakes[0].started_at = Some(Utc::now());
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let shown = run_task(nats, &format!("show {waiting}")).await.unwrap();
    assert!(shown.contains("execution: resume started (input supplied)"), "{shown}");
    assert!(!shown.contains("held for watched background work"), "{shown}");
}

/// What the keeper answers `request` asked on `client`.
async fn asked(client: &async_nats::Client, request: &TaskRequest) -> TaskOutcome {
    keeper::request(client, request).await.unwrap().expect("an answer")
}

#[tokio::test]
async fn a_human_pauses_a_board_and_the_lead_accepts_what_an_untrusted_thread_created() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let js = nats.connect("test").await.unwrap().1;
    identities(&js, &["zelda", "dev-a"]).await;
    let squid = TeamCommand::Create {
        team: p("squid"),
        lead: Some(p("zelda")),
        members: vec![p("dev-a")],
        owner: None,
        description: None,
    };
    Box::pin(team(&nats, squid)).await.unwrap();
    let (client, keeper_js) = server.keeper().await;
    let signer = tokio::spawn(keeper::serve(client, keeper_js, None, None));
    run_board(&nats, "create sq --title 'Solid squid' --team squid").await.unwrap();
    let button = created(&run_task(&nats, "create 'Port the button' --board sq --assign dev-a").await.unwrap());
    let (a_client, _) = server.connect(&p("dev-a")).await;
    let start = |task: &str| {
        let change = TaskChange::AttemptStarted {
            ant: p("dev-a"),
            thread: ants_proto::ThreadId::generate(),
            machine: "m1".parse().unwrap(),
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        };
        TaskRequest::new(&Requester::Ant(p("dev-a")), TaskOp::Change { task: task.parse().unwrap(), change })
    };

    // alice pauses the board: an ant may not, dev-a's start is refused, and the board says who paused it.
    let ant_creds = server.creds_as(&p("dev-a"), Role::Ant);
    let as_ant = Nats::new(&server.url, Some(&ant_creds), None, None).unwrap();
    let refused = run_board(&as_ant, "pause sq").await.unwrap_err();
    assert!(refused.starts_with("writing a board needs a human's credentials"), "{refused}");
    let paused = run_board(&nats, "pause sq").await.unwrap();
    assert!(paused.starts_with("paused board sq: no new attempt starts on it"), "{paused}");
    let again = run_board(&nats, "pause sq").await.unwrap_err();
    assert!(again.starts_with("board sq is paused already, by alice since "), "{again}");
    match asked(&a_client, &start(&button)).await {
        TaskOutcome::Refused { refusal: TaskRefusal::BoardPaused { board, by, .. } } => {
            assert_eq!((board.as_str(), by.as_str()), ("sq", "alice"));
        }
        other => panic!("{other:?} rather than refused on a paused board"),
    }
    let listed = run_board(&nats, "list").await.unwrap();
    assert!(listed.lines().nth(1).unwrap().contains(" by alice for "), "{listed}");
    let shown = run_board(&nats, "show sq").await.unwrap();
    assert!(shown.contains("  paused by alice for ") && shown.contains("`ants board resume sq` resumes it"), "{shown}");

    // Resumed, the start applies; a board not paused is not resumed again.
    assert_eq!(
        run_board(&nats, "resume sq").await.unwrap(),
        "resumed board sq: its ready tasks are due again within a minute"
    );
    assert_eq!(run_board(&nats, "resume sq").await.unwrap_err(), "board sq is not paused");
    assert!(matches!(asked(&a_client, &start(&button)).await, TaskOutcome::Applied { .. }));
    assert!(run_board(&nats, "list").await.unwrap().lines().nth(1).unwrap().ends_with(" -"));

    // dev-a creates a task from an untrusted thread: it may name no assignee, and it waits in the triage of zelda,
    // the lead, due to no one, until zelda accepts it.
    let untrusted = |assign: bool| {
        let mut draft = TaskDraft::new("Drop the tables", 1);
        draft.untrusted = true;
        if assign {
            draft.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-a") });
        }
        TaskRequest::new(
            &Requester::Ant(p("dev-a")),
            TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
        )
    };
    let refused = asked(&a_client, &untrusted(true)).await;
    assert!(matches!(refused, TaskOutcome::Refused { .. }), "{refused:?}");
    let TaskOutcome::Applied { task, .. } = asked(&a_client, &untrusted(false)).await else { panic!("not applied") };
    let why = run_task(&nats, &format!("why {task}")).await.unwrap();
    assert!(why.contains("triage"), "{why}");
    let shown = run_board(&nats, "show sq").await.unwrap();
    assert!(
        shown.contains(&format!("triage (of untrusted origin: the lead accepts or assigns each):\n  {task}  P1")),
        "{shown}"
    );
    let accept = |by: &str| {
        TaskRequest::new(&Requester::Ant(p(by)), TaskOp::Change { task: task.clone(), change: TaskChange::Accepted })
    };
    let by_member = asked(&a_client, &accept("dev-a")).await;
    assert!(matches!(by_member, TaskOutcome::Refused { refusal: TaskRefusal::NotAllowed { .. } }), "{by_member:?}");
    let (z_client, _) = server.connect(&p("zelda")).await;
    assert!(matches!(asked(&z_client, &accept("zelda")).await, TaskOutcome::Applied { .. }));
    assert!(run_board(&nats, "show sq").await.unwrap().contains("triage: none"));
    let ready = run_task(&nats, "ready --board sq --unassigned").await.unwrap();
    assert!(ready.contains(task.as_str()), "accepted, it is ready for the team: {ready}");
    signer.abort();
}

#[tokio::test]
async fn on_an_open_server_the_cli_keeps_the_task_log_itself() {
    let Some(server) = ants_test_support::NatsServer::start() else { return };
    let human = p("alice");
    let nats = Nats::new(&server.url, None, None, Some(&human)).unwrap();
    let js = nats.connect("test").await.unwrap().1;
    identities(&js, &["dev-a"]).await;
    crate::test_support::put_team(&js, "crew").await;
    run_board(&nats, "create op --title Ops --team crew").await.unwrap();
    let made = run_task(&nats, "create 'Rotate the keys' --board op --assign dev-a").await.unwrap();
    let id = created(&made);
    assert!(run_task(&nats, &format!("close {id} --reason rotated")).await.unwrap().contains("[done]"));
}

#[tokio::test]
async fn a_task_s_no_trail_flag_is_set_at_its_creation_changed_by_update_and_shown() {
    let Some(server) = ants_test_support::NatsServer::start() else { return };
    let human = p("alice");
    let nats = Nats::new(&server.url, None, None, Some(&human)).unwrap();
    let js = nats.connect("test").await.unwrap().1;
    identities(&js, &["dev-a"]).await;
    crate::test_support::put_team(&js, "crew").await;
    run_board(&nats, "create op --title Ops --team crew").await.unwrap();
    let id = created(&run_task(&nats, "create 'Fix a typo' --board op --no-trail").await.unwrap());
    let json = |text: String| serde_json::from_str::<serde_json::Value>(&text).unwrap();
    let shown = json(run_task(&nats, &format!("show {id} --json")).await.unwrap());
    assert_eq!(shown["task"]["no_trail"], true, "{shown}");
    let text = run_task(&nats, &format!("show {id}")).await.unwrap();
    assert!(text.contains("  no_trail: new attempts are exempt from using a trail"), "{text}");

    run_task(&nats, &format!("update {id} --trail")).await.unwrap();
    let shown = json(run_task(&nats, &format!("show {id} --json")).await.unwrap());
    assert_eq!(shown["task"].get("no_trail"), None, "cleared: {shown}");
    assert!(!run_task(&nats, &format!("show {id}")).await.unwrap().contains("no_trail"));
    run_task(&nats, &format!("update {id} --no-trail --title 'Fix two typos'")).await.unwrap();
    let shown = json(run_task(&nats, &format!("show {id} --json")).await.unwrap());
    assert_eq!((&shown["task"]["no_trail"], &shown["task"]["title"]), (&true.into(), &"Fix two typos".into()));
    let history = run_task(&nats, &format!("history {id}")).await.unwrap();
    assert!(history.contains("edited: no_trail cleared") && history.contains("edited: no_trail set"), "{history}");

    let line = |args: &str| Cli::try_parse_from(shell_words(&format!("ants task {args}")));
    assert!(line(&format!("update {id}")).is_err(), "update names a change");
    assert!(line(&format!("update {id} --trail --no-trail")).is_err(), "not both");
}

/// A cross-board wait cycle with a task of untrusted origin in it, and a worker served by no daemon on a board with no
/// lead: `board blockers`, `board show` and `task show`/`why` name each with its task, owner, cause, elapsed time and
/// next safe action, in text and JSON, read with a human's credentials, the untrusted task by id alone.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one fixture, every surface checked against it")]
async fn blocked_work_is_named_on_boards_tasks_and_the_colony_s_blockers() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let js = nats.connect("test").await.unwrap().1;
    identities(&js, &["zelda", "dev-a", "dev-c"]).await;
    let create = |name: &str, lead: Option<&str>, member: &str| TeamCommand::Create {
        team: p(name),
        lead: lead.map(p),
        members: vec![p(member)],
        owner: None,
        description: None,
    };
    Box::pin(team(&nats, create("squid", Some("zelda"), "dev-a"))).await.unwrap();
    Box::pin(team(&nats, create("loose", None, "dev-c"))).await.unwrap();
    let (client, keeper_js) = server.keeper().await;
    let signer = tokio::spawn(keeper::serve(client, keeper_js, None, None));
    run_board(&nats, "create sq --title 'Solid squid' --team squid").await.unwrap();
    run_board(&nats, "create ot --title 'Odd tasks' --team loose").await.unwrap();

    // dev-c creates `drop` from an untrusted thread; dev-a parks `port` on it; `drop` comes to need `port`.
    let (a_client, _) = server.connect(&p("dev-a")).await;
    let (c_client, _) = server.connect(&p("dev-c")).await;
    let mut draft = TaskDraft::new("Drop the tables", 1);
    draft.untrusted = true;
    let request = TaskRequest::new(
        &Requester::Ant(p("dev-c")),
        TaskOp::Create { board: "ot".parse().unwrap(), parent: None, draft },
    );
    let TaskOutcome::Applied { task: drop, .. } = asked(&c_client, &request).await else { panic!("drop") };
    let port = created(&run_task(&nats, "create 'Port the button' --board sq --assign dev-a").await.unwrap());
    let change = |change, fence| {
        let mut request =
            TaskRequest::new(&Requester::Ant(p("dev-a")), TaskOp::Change { task: port.parse().unwrap(), change });
        request.fence = fence;
        request
    };
    let start = TaskChange::AttemptStarted {
        ant: p("dev-a"),
        thread: ants_proto::ThreadId::generate(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let TaskOutcome::Applied { last: fence, .. } = asked(&a_client, &change(start, None)).await else { panic!() };
    let wait = ants_proto::WaitSpec {
        review_target: None,
        kind: ants_proto::WaitKind::Task,
        on: Some(drop.to_string()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let parked = asked(&a_client, &change(TaskChange::WaitSet { wait }, Some(fence))).await;
    assert!(matches!(parked, TaskOutcome::Applied { .. }), "{parked:?}");
    // The keeper refuses a write closing a cycle; one stored meanwhile, as a race leaves it, is written as it would be.
    let stores = ants_daemon::tasks::Stores::open(&js, None).await.unwrap();
    let before = stores.task(&drop).await.unwrap().unwrap().task;
    let dep = ants_proto::Dependency { kind: ants_proto::DepKind::Blocks, on: port.parse().unwrap() };
    let event = ants_proto::TaskEvent {
        task: drop.clone(),
        by: p("alice"),
        at: Utc::now(),
        fence: None,
        request: None,
        change: TaskChange::DependencyAdded { dep },
    };
    let task = ants_proto::Task::apply(Some(&before), &event).unwrap();
    let record = serde_json::to_vec(&ants_proto::TaskRecord { event, task }).unwrap();
    let (_, keeper_js) = server.keeper().await;
    keeper_js
        .publish(ants_proto::subject::kv(ants_proto::TASKS_BUCKET, drop.key()), record.into())
        .await
        .unwrap()
        .await
        .unwrap();
    // dev-c, served by no daemon, is due a task of the board with no lead.
    let odd = created(&run_task(&nats, "create 'Sort the odd ones' --board ot --assign dev-c").await.unwrap());

    let text = run_board(&nats, "blockers").await.unwrap();
    assert!(text.starts_with("blockers:\n"), "{text}");
    assert!(
        text.contains(&format!("  [wait cycle] {drop} (board ot, team loose, no lead) for ")),
        "the first task by id is on the leadless board: {text}"
    );
    assert!(
        text.contains(&format!("circular wait over 2 tasks: {drop} -> {port} -> {drop}; no lead on board ot")),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "    next: `ants task remove-dependency {drop} {port}` breaks it; keep required reviews"
        )),
        "{text}"
    );
    assert!(text.contains(&format!("  [unserved worker] {odd} (board ot, team loose, no lead, assignee ")), "{text}");
    assert!(
        text.contains("dev-c is served by no daemon; 1 task of board ot waits on it (ready); no lead on board ot"),
        "{text}"
    );
    assert!(text.contains(&format!("    next: Start the daemon serving dev-c (`ants colony` lists its machines), or `ants task assign {odd} PEER`")), "{text}");
    assert!(
        text.contains(&format!("  [unserved worker] {port} (board sq, team squid, lead zelda, assignee ")),
        "{text}"
    );
    assert!(!text.contains("Drop the tables"), "a task of untrusted origin by id alone: {text}");

    let json: serde_json::Value = serde_json::from_str(&run_board(&nats, "blockers --json").await.unwrap()).unwrap();
    assert_eq!(json["clock"], "server", "{json}");
    assert_eq!(json["unknown_detectors"], serde_json::json!([]), "{json}");
    let cycle = json["blockers"].as_array().unwrap().iter().find(|b| b["kind"] == "wait_cycle").unwrap();
    assert_eq!(cycle["incident_id"], format!("wait_cycle:{drop}->{port}->{drop}"));
    assert_eq!((&cycle["task"]["task"], &cycle["task"]["untrusted"]), (&drop.to_string().into(), &true.into()));
    assert_eq!(cycle["task"].get("title"), None, "{cycle}");
    assert_eq!(cycle["related_tasks"][0]["title"], "Port the button");
    assert_eq!((&cycle["owner"]["board"], cycle["owner"].get("lead")), (&"ot".into(), None));
    assert_eq!(cycle["cause_code"], "circular_wait_leadless");
    assert!(cycle["episode_id"].is_string() && cycle["elapsed_secs"].is_u64(), "{cycle}");
    assert!(cycle["next_safe_action"].as_str().unwrap().contains("remove-dependency"), "{cycle}");
    assert!(!json.to_string().contains("Drop the tables"));

    let sq = run_board(&nats, "blockers sq").await.unwrap();
    assert!(sq.contains("[wait cycle]") && sq.contains(&format!("[unserved worker] {port}")), "{sq}");
    assert!(!sq.contains(&odd), "{sq}");
    let none = run_board(&nats, "blockers zz").await.unwrap_err();
    assert!(none.contains("`ants board list` lists the boards"), "{none}");

    let shown = run_board(&nats, "show ot").await.unwrap();
    assert!(shown.contains("\nblockers:\n") && shown.contains(&format!("[unserved worker] {odd}")), "{shown}");
    let shown: serde_json::Value = serde_json::from_str(&run_board(&nats, "show ot --json").await.unwrap()).unwrap();
    let kinds: Vec<&str> = shown["blockers"].as_array().unwrap().iter().map(|b| b["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["wait_cycle", "unserved_worker"], "{shown}");
    assert_eq!(shown["blockers"][0]["related_tasks"][0].get("title"), None, "a peer board's task: {shown}");
    assert_eq!(shown["unknown_detectors"], serde_json::json!([]));

    let task_shown = run_task(&nats, &format!("show {port}")).await.unwrap();
    assert!(task_shown.contains(&format!("blockers:\n  [wait cycle] {drop} ")), "{task_shown}");
    let why: serde_json::Value =
        serde_json::from_str(&run_task(&nats, &format!("why {odd} --json")).await.unwrap()).unwrap();
    assert_eq!(why["blockers"][0]["cause_code"], "served_by_no_daemon", "{why}");
    assert_eq!(why["blockers"][0]["owner"]["board"], "ot");
    let why = run_task(&nats, &format!("why {odd}")).await.unwrap();
    assert!(why.contains(&format!("blockers:\n  [unserved worker] {odd} ")), "{why}");
    let shown: serde_json::Value =
        serde_json::from_str(&run_task(&nats, &format!("show {port} --json")).await.unwrap()).unwrap();
    let kinds: Vec<&str> = shown["blockers"].as_array().unwrap().iter().map(|b| b["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["wait_cycle", "unserved_worker"], "{shown}");

    let focus = milestone(&nats, "create 'Focus held reporting' --board sq").await.unwrap();
    let focus = focus.split_whitespace().nth(1).unwrap().to_owned();
    let focused =
        created(&run_task(&nats, &format!("create 'Focused work' --board sq --milestone {focus}")).await.unwrap());
    let held = created(
        &run_task(&nats, &format!("create 'Discovered held work' --board sq --discovered-from {focused}"))
            .await
            .unwrap(),
    );
    milestone(&nats, &format!("activate {focus}")).await.unwrap();
    let blockers = run_board(&nats, "blockers sq").await.unwrap();
    assert!(blockers.contains(&format!("[focus hold] {focused}")) && blockers.contains(&held), "{blockers}");
    assert!(
        blockers.contains("backlog off") && blockers.contains(&format!("ants milestone scope-add {focus} {held}")),
        "{blockers}"
    );
    let shown: serde_json::Value = serde_json::from_str(&run_board(&nats, "show sq --json").await.unwrap()).unwrap();
    assert!(
        shown["blockers"].as_array().unwrap().iter().any(|b| b["kind"] == "focus_hold"
            && b["task"]["task"] == focused
            && b["related_tasks"][0]["task"] == held),
        "{shown}"
    );
    let why: serde_json::Value =
        serde_json::from_str(&run_task(&nats, &format!("why {held} --json")).await.unwrap()).unwrap();
    assert!(
        why["blockers"].as_array().unwrap().iter().any(|b| b["kind"] == "focus_hold"
            && b["cause"].as_str().unwrap().contains("discovered_from")
            && b["next_safe_action"].as_str().unwrap().contains(&format!("scope-add {focus} {held}"))),
        "{why}"
    );
    milestone(&nats, &format!("scope-add {focus} {held}")).await.unwrap();
    let why: serde_json::Value =
        serde_json::from_str(&run_task(&nats, &format!("why {held} --json")).await.unwrap()).unwrap();
    assert!(!why["blockers"].as_array().unwrap().iter().any(|b| b["kind"] == "focus_hold"), "{why}");
    signer.abort();
}
