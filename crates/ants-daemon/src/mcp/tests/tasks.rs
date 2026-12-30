//! The task tools against a keeper of the daemon's own on a throwaway bus: `task` creates, lists and shows tasks and
//! adds and removes labeled references, `task show` and `task why` name the unserved worker a ready task waits on,
//! `task_wait` parks the task in hand on the session's thread and `task_done` closes it once its wait fired and a
//! trail run is linked to its attempt, a thread holding no task has nothing to declare, a review's `task_done` done
//! carries its verdict and waits for a trail or a reason for none, a pull request wait links the pull request named as
//! the task's result or waits on the task's own when it names none, a wait on review links the pull request it names, its reviews naming it,
//! and says so when none is linked, `task_release` sends a task another ant asked for to the requester's lead,
//! an untrusted thread reads the tasks and changes none, a task it creates going to the lead's triage marked of
//! untrusted origin, which `task show` and `task why` say, and `run_trail` links the run it starts to the live attempt
//! on its thread, so that `task_done` done is accepted, a run from another thread counting for none and a link the
//! keeper refuses leaving the run going, unlinked, as its answer says; on the thread of an attempt at a task of
//! untrusted origin, `run_trail` refuses a script, as `save_trail` refuses a save, and runs a saved trail as an
//! untrusted run, while a trusted task's attempt runs a script as any trusted thread does; that thread creates tasks
//! only into the lead's triage, of untrusted origin, and is refused every other task and team change but the attempt's
//! own `task_wait`, `task_done` and `task_release`, as is a thread whose attempt cannot be read, whose own declarations
//! still reach the keeper. The thread stays untrusted so once the attempt ended, across a restart too. Closing a task as done suggests saving the script its attempt ran as its trail, when that
//! worked and is not saved, and credits the runs linked to its attempt with its outcome on the trail map. The gate path
//! answers agy's `PreToolUse` hook from the gate of the attempt on the thread its token names.

use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    Assignee, CreditSource, DueReason, RatingOutcome, Requester, RunState, TaskChange, TaskDraft, TaskDue, TaskId,
    TaskOp, TaskOutcome, TaskRequest, WaitKind, WaitOutcome,
};
use ants_test_support::NatsServer;

use super::*;
use crate::tasks::Stores;
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::{add_board, bus_with_board, create_on};

mod milestones;

/// An MCP server for `ant` serving the task tools on `server`'s bus, with an asker of its own for the test, and the
/// stores.
async fn serving(home: &Path, ant: &str, server: &NatsServer) -> (Mcp, Asker, Stores) {
    serving_with_colony(home, ant, server, Arc::new(|| Box::pin(async { Ok(Vec::new()) }))).await
}

fn serving_with_colony<'a>(
    home: &'a Path,
    ant: &'a str,
    server: &'a NatsServer,
    colony: Colony,
) -> std::pin::Pin<Box<dyn Future<Output = (Mcp, Asker, Stores)> + 'a>> {
    Box::pin(async move {
        let (client, js) = bus_with_board(server).await;
        let outbox: Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
        let stores = Stores::open(&js, None).await.unwrap();
        let access = TaskAccess::local(stores.clone(), client.clone(), js.clone(), None);
        let humans = Registry::new(ants_test_support::human());
        let mcp =
            Mcp::start(user(ant), home, outbox, colony, Arc::<MemoryNotes>::default(), humans, None).await.unwrap();
        mcp.with_tasks(access);
        let asker = Asker::local(client, &js, None).await.unwrap();
        (mcp, asker, stores)
    })
}

async fn task_tools(
    home: &Path,
    ant: &str,
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    outbox: Outbox,
) -> Mcp {
    let tasks = TaskAccess::local(Stores::open(js, None).await.unwrap(), client.clone(), js.clone(), None);
    task_tools_with_access(home, ant, tasks, outbox).await
}

async fn task_tools_with_access(home: &Path, ant: &str, tasks: TaskAccess, outbox: Outbox) -> Mcp {
    let colony: Colony = Arc::new(|| Box::pin(async { Ok(Vec::new()) }));
    let humans = Registry::new(ants_test_support::human());
    let mcp = Mcp::start(user(ant), home, outbox, colony, Arc::<MemoryNotes>::default(), humans, None).await.unwrap();
    mcp.with_tasks(tasks);
    mcp
}

fn applied(outcome: Option<TaskOutcome>) -> (TaskId, u64) {
    match outcome {
        Some(TaskOutcome::Applied { task, last }) => (task, last),
        other => panic!("{other:?} rather than applied"),
    }
}

/// `ant`'s live attempt at `task` on `thread`, started as its daemon would.
async fn start_attempt(asker: &Asker, ant: &str, task: &TaskId, thread: &ThreadId) {
    let started = TaskChange::AttemptStarted {
        ant: user(ant),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(user(ant)), TaskOp::Change { task: task.clone(), change: started });
    applied(asker.ask(&request).await.unwrap());
}

#[tokio::test]
async fn a_slow_ordinary_digest_and_live_required_attempt_recover_without_losing_ownership_or_the_gate() {
    use std::time::Duration;

    use crate::tasks::tests::ReadKind;

    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-slow-gate"), "dev-a", &server).await;
    let digest = crate::tasks::leads::Digest {
        notes: Vec::new(),
        items: vec![crate::tasks::leads::Item {
            concern: crate::tasks::leads::Concern::Held,
            task: "sq-a".parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        }],
    };
    let digest = Envelope::on_thread(
        crate::tasks::leads::digest_thread(&user("dev-a")),
        user("dev-a"),
        user("dev-a"),
        digest.text(),
    )
    .woken_by(crate::provider::ANTS)
    .waking(digest.wake_id(&user("dev-a")));
    stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
    let turn = mcp.begin_checked(&digest).await.unwrap();
    assert!(mcp.task_attempt(&digest.thread_id).is_none());
    drop(turn);

    let current = from_human();
    let assigned = create_on("sq", &crate::tasks::keeper::tests::human(), "Build", |draft| {
        draft.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    });
    let (task, _) = applied(asker.ask(&assigned).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let fence = entry(&stores, "dev-a", &task).await.unwrap().fence.unwrap();
    stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
    stores.slow_reads(ReadKind::Task, Duration::from_secs(4), 1);
    let turn = mcp.begin_checked(&current).await.unwrap();
    let gate = mcp.task_attempt(&current.thread_id).unwrap();
    assert_eq!((gate.task.clone(), gate.fence, gate.required), (task.clone(), fence, true));
    assert!(mcp.can_join_attempt(&current).await.unwrap());
    assert!(gate.refusal(true).await.unwrap().contains("requires a trail before development"));
    assert!(
        mcp.can_join_attempt(&Envelope::on_thread(ThreadId::generate(), user("dev-a"), user("dev-a"), "other"))
            .await
            .unwrap()
    );
    let wake = Envelope::on_thread(ThreadId::generate(), user("dev-a"), user("dev-a"), "wrong thread")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, fence));
    assert!(mcp.begin_checked(&wake).await.is_err(), "the wake cannot take the same fence on another thread");
    assert_eq!(mcp.task_attempt(&current.thread_id).unwrap().fence, fence);
    drop(turn);
}

/// Links a trail run to the live attempt of dev-a at `task`, as `run_trail` does from the attempt's `thread`.
async fn link_run(asker: &Asker, stores: &Stores, task: &TaskId, thread: &ThreadId) {
    let fence = entry(stores, "dev-a", task).await.unwrap().fence;
    let link = TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() };
    let link = TaskOp::Change { task: task.clone(), change: link };
    let request = TaskRequest {
        fence,
        thread_id: Some(thread.clone()),
        ..TaskRequest::new(&Requester::Ant(user("dev-a")), link)
    };
    applied(asker.ask(&request).await.unwrap());
}

async fn entry(stores: &Stores, holder: &str, task: &TaskId) -> Option<TaskDue> {
    stores.due(&user(holder)).await.unwrap().into_iter().find(|d| d.task == *task)
}

#[tokio::test]
async fn an_ant_adds_and_removes_references_on_its_task_before_any_attempt() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-references"), "dev-b", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = |ant| {
        let draft = TaskDraft { assignee: Some(Assignee::Ant { ant: user(ant) }), ..TaskDraft::new("Parse dates", 2) };
        TaskRequest::new(
            &Requester::Human(ants_test_support::human()),
            TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
        )
    };
    let (mine, _) = applied(asker.ask(&create("dev-b")).await.unwrap());
    let (other, _) = applied(asker.ask(&create("dev-a")).await.unwrap());
    let target = "https://example.com/design";
    let add = |task: &TaskId| serde_json::json!({"action": "add_reference", "task": task, "label": "Design draft", "url": target});
    let (ok, text) = call(&client, "task", add(&other)).await;
    assert!(!ok && text.contains("neither assigned to it nor its own"), "{text}");
    let (ok, text) = call(&client, "task", add(&mine)).await;
    assert!(ok, "{text}");
    let show = serde_json::json!({"action": "show", "task": mine});
    let (ok, text) = call(&client, "task", show.clone()).await;
    assert!(ok && text.contains(&format!("\nreference: Design draft: {target}\n")), "{text}");
    let remove = serde_json::json!({"action": "remove_reference", "task": mine, "url": target});
    let (ok, text) = call(&client, "task", remove).await;
    assert!(ok, "{text}");
    let (ok, text) = call(&client, "task", show).await;
    assert!(ok && !text.contains("\nreference:") && text.contains("dev-b reference_removed:"), "{text}");
    let task = stores.last(&mine).await.unwrap().unwrap();
    assert!(task.attempt.is_none() && task.links.is_empty());
}

#[tokio::test]
async fn show_and_why_name_the_unserved_worker_a_ready_task_waits_on() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-blockers"), "dev-b", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = |assignee| {
        let draft = TaskDraft { assignee, ..TaskDraft::new("Parse dates", 2) };
        TaskRequest::new(
            &Requester::Human(ants_test_support::human()),
            TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
        )
    };
    let (due, _) = applied(asker.ask(&create(Some(Assignee::Ant { ant: user("dev-a") }))).await.unwrap());
    let (pooled, _) = applied(asker.ask(&create(None)).await.unwrap());
    assert!(entry(&stores, "dev-a", &due).await.is_some(), "due to dev-a");
    for action in ["show", "why"] {
        let (ok, text) = call(&client, "task", serde_json::json!({"action": action, "task": due})).await;
        assert!(ok, "{text}");
        let line = text.lines().find(|l| l.starts_with("- unserved worker: task ")).unwrap_or_else(|| panic!("{text}"));
        assert!(line.contains(&format!("task {due} (board sq, ")) && line.contains("assignee dev-a"), "{line}");
        assert!(line.contains("dev-a is ") && line.contains("Next safe action: "), "{line}");
        assert!(!line.contains("Parse dates"), "named by id alone: {line}");
        let (ok, text) = call(&client, "task", serde_json::json!({"action": action, "task": pooled})).await;
        assert!(ok && !text.contains("unserved worker"), "{text}");
    }
}

#[tokio::test]
async fn show_and_why_name_disabled_dispatch_even_when_the_worker_accepts_messages() {
    let Some(server) = NatsServer::start() else { return };
    let entry = ants_proto::ColonyEntry {
        dispatch: Some(false),
        accepting: Some(true),
        ..ants_test_support::colony_entry("dev-b", "m1")
    };
    let colony: Colony = Arc::new(move || {
        let entry = entry.clone();
        Box::pin(async move { Ok(vec![entry]) })
    });
    let (mcp, asker, _) = serving_with_colony(&home("tasks-dispatch-off"), "dev-a", &server, colony).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let draft = TaskDraft {
        kind: ants_proto::TaskKind::Review,
        assignee: Some(Assignee::Ant { ant: user("dev-b") }),
        ..TaskDraft::new("Review dates", 2)
    };
    let request = TaskRequest::new(
        &Requester::Human(ants_test_support::human()),
        TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
    );
    let (task, _) = applied(asker.ask(&request).await.unwrap());
    for action in ["show", "why"] {
        let (ok, text) = call(&client, "task", serde_json::json!({"action": action, "task": task})).await;
        assert!(ok && text.contains("dispatch = false") && text.contains("dev-b"), "{text}");
        assert!(text.contains("Enable dispatch for dev-b"), "{text}");
    }
}

#[tokio::test]
async fn an_ant_adds_and_removes_dependencies_on_its_task_across_boards_and_show_lists_who_waits() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-dependencies"), "dev-b", &server).await;
    let (_client, js) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    add_board(&js, "ot").await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let human = Requester::Human(ants_test_support::human());
    let assigned = |ant| move |d: &mut TaskDraft| d.assignee = Some(Assignee::Ant { ant: user(ant) });
    let (mine, _) = applied(asker.ask(&create_on("sq", &human, "Use the API", assigned("dev-b"))).await.unwrap());
    let (theirs, _) = applied(asker.ask(&create_on("ot", &human, "Build the API", assigned("dev-a"))).await.unwrap());
    let (unrelated, _) = applied(asker.ask(&create_on("ot", &human, "Elsewhere", assigned("dev-a"))).await.unwrap());

    let depend = |action: &str, on: &TaskId, kind: Option<&str>| serde_json::json!({"action": action, "task": mine, "on": on, "dependency": kind});
    let (ok, text) = call(&client, "task", depend("add_dependency", &theirs, None)).await;
    assert!(ok && text.contains("now depends on") && text.contains("blocked by it"), "{text}");
    let (ok, text) = call(&client, "task", depend("add_dependency", &theirs, None)).await;
    assert!(!ok && text.contains("depends on"), "twice: {text}");
    let (ok, text) = call(&client, "task", depend("add_dependency", &unrelated, Some("related"))).await;
    assert!(ok, "{text}");
    let (ok, text) = call(&client, "task", depend("add_dependency", &unrelated, Some("parent_child"))).await;
    assert!(!ok && text.contains("blocks or related"), "{text}");
    assert!(entry(&stores, "dev-b", &mine).await.is_none_or(|e| e.reason != DueReason::Ready), "blocked");

    let show = |task: &TaskId| serde_json::json!({"action": "show", "task": task});
    let (ok, text) = call(&client, "task", show(&mine)).await;
    assert!(ok && text.contains(&format!("\nblocked by: {theirs}\n")), "{text}");
    let (ok, text) = call(&client, "task", show(&theirs)).await;
    assert!(ok && text.contains(&format!("\nblocks: {mine} (open)\n")), "on its own board's other side: {text}");
    let (ok, text) = call(&client, "task", show(&unrelated)).await;
    assert!(ok && text.contains(&format!("\nrelated by: {mine} (open)\n")) && !text.contains("\nblocks:"), "{text}");

    let (ok, text) = call(&client, "task", depend("remove_dependency", &theirs, None)).await;
    assert!(ok && text.contains("no longer depends on"), "{text}");
    let (ok, text) = call(&client, "task", depend("remove_dependency", &theirs, None)).await;
    assert!(!ok && text.contains("no such dependency"), "{text}");
    let (ok, text) = call(&client, "task", show(&theirs)).await;
    assert!(ok && !text.contains("\nblocks:"), "{text}");
    assert_eq!(entry(&stores, "dev-b", &mine).await.map(|e| e.reason), Some(DueReason::Ready));

    // Another ant's task is not the ant's to change.
    let other = serde_json::json!({"action": "add_dependency", "task": unrelated, "on": mine});
    let (ok, text) = call(&client, "task", other).await;
    assert!(!ok && text.contains("neither assigned to it nor its own"), "{text}");
}

#[tokio::test]
async fn the_task_in_hand_is_parked_on_a_wait_then_closed_from_its_thread() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-hand");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;

    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok && text.starts_with("Created task sq-") && text.ends_with(", assigned to dev-a."), "{text}");
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "list"})).await;
    assert!(ok && text.contains(&format!("- {task} (priority 2): ready")) && text.contains("- sq: Squid"), "{text}");

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "done"})).await;
    assert!(!ok && text.starts_with("no task is in hand on this thread"), "{text}");

    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(turn);
    let note = serde_json::json!({"action": "note", "task": task.as_str(), "note": "working"});
    let (ok, text) = call(&client, "task", note.clone()).await;
    assert!(!ok && text.contains("requires a trail before development"), "outside the turn: {text}");
    let turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "task", note.clone()).await;
    assert!(!ok && text.contains("requires a trail before development"), "{text}");
    for action in ["show", "why"] {
        let (ok, text) = call(&client, "task", serde_json::json!({"action": action, "task": task.as_str()})).await;
        assert!(ok && text.contains("requires a trail before development") && text.contains("run_trail"), "{text}");
    }

    let pr = "https://forge.example/pr/7";
    let args = serde_json::json!({"kind": "pull_request", "on": pr, "deadline": "2h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked, waiting on pull request {pr} until")), "{text}");
    // Woken by something other than the wait, the ant replaces it.
    let args = serde_json::json!({"kind": "time", "deadline": "3h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    let replaced = format!("in place of its wait on pull request {pr} until");
    assert!(ok && text.starts_with(&format!("Task {task} is parked")) && text.contains(&replaced), "{text}");
    let parked = entry(&stores, "dev-a", &task).await.unwrap();
    assert_eq!((parked.reason, parked.wait.map(|w| w.kind)), (DueReason::Parked, Some(WaitKind::Time)));

    let fired = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
    let mut request =
        TaskRequest::new(&Requester::Ant(user("dev-a")), TaskOp::Change { task: task.clone(), change: fired });
    request.fence = parked.fence;
    applied(asker.ask(&request).await.unwrap());
    assert_eq!(entry(&stores, "dev-a", &task).await.unwrap().reason, DueReason::WaitFired);

    let restart = async || {
        let (mcp, _) = start(&home).await;
        let (client, js) = crate::bus::connect(&server.url, None, None, &user("dev-a"), "test").await.unwrap();
        mcp.with_tasks(TaskAccess::local(stores.clone(), client, js, None));
        let (url, token) = http_server(&mcp, &current.thread_id);
        (mcp, http_client(&url, &token).await)
    };
    drop((turn, client, mcp));
    let (mcp, client) = restart().await;
    let answered = Envelope::on_thread(current.thread_id.clone(), ants_test_support::human(), user("dev-a"), "ready");
    let turn = mcp.begin_checked(&answered).await.unwrap();
    assert_eq!(mcp.task_attempt(&current.thread_id).unwrap().fence, parked.fence.unwrap());
    let (ok, text) = call(&client, "task", note.clone()).await;
    assert!(!ok && text.contains("requires a trail before development"), "a reply after restart: {text}");

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "merged as #7"})).await;
    assert!(!ok && text.contains("find_trails and run_trail") && text.contains("no_trail"), "{text}");
    let run = TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    let mut request =
        TaskRequest::new(&Requester::Ant(user("dev-a")), TaskOp::Change { task: task.clone(), change: run });
    request.fence = parked.fence;
    request.thread_id = Some(current.thread_id.clone());
    applied(asker.ask(&request).await.unwrap());
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    assert!(ok && text.contains("trail required; trail runs: run-7"), "{text}");
    assert!(text.contains(&format!("\nthread {} for dev-a (the ant's own)\n", current.thread_id)), "{text}");
    let (ok, text) = call(&client, "task", note.clone()).await;
    assert!(ok, "linked run opens the gate on the current turn: {text}");
    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "person", "on": ants_test_support::human()})).await;
    assert!(ok, "{text}");
    drop((turn, client, mcp));

    let (mcp, client) = restart().await;
    let _turn = mcp.begin_checked(&answered).await.unwrap();
    assert_eq!(mcp.task_attempt(&current.thread_id).unwrap().fence, parked.fence.unwrap());
    let (ok, text) = call(&client, "task", note).await;
    assert!(ok, "a linked run still opens the gate after restart: {text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "merged as #7"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as done; its attempt has ended.")));
    assert!(entry(&stores, "dev-a", &task).await.is_none(), "nothing held or due");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    assert!(ok && text.contains("reason: merged as #7") && text.contains("closed done: merged as #7"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "again", "task": task.to_string()})).await;
    assert!(!ok && text.starts_with(&format!("dev-a holds no live attempt at task {task}")), "{text}");
}

#[tokio::test]
async fn task_wait_retries_the_held_queue_and_never_treats_an_unreadable_queue_as_no_task() {
    use std::time::Duration;

    use crate::tasks::tests::ReadKind;

    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-slow-held"), "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let assigned = create_on("sq", &crate::tasks::keeper::tests::human(), "Park work", |draft| {
        draft.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    });
    let (task, _) = applied(asker.ask(&assigned).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let fence = entry(&stores, "dev-a", &task).await.unwrap().fence.unwrap();

    let args = serde_json::json!({"kind": "time", "deadline": "1h"});
    stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
    let before = stores.read_calls(ReadKind::Queue);
    let (ok, text) = call(&client, "task_wait", args.clone()).await;
    assert!(ok && text.contains(&format!("Task {task} is parked")), "{text}");
    assert_eq!(stores.read_calls(ReadKind::Queue) - before, 2);
    let parked = stores.last(&task).await.unwrap().unwrap();
    assert_eq!(parked.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(parked.wait.as_ref().unwrap().kind, WaitKind::Time);

    stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 2);
    let before = stores.read_calls(ReadKind::Queue);
    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "time", "deadline": "2h", "task": task})).await;
    assert!(!ok && text.contains("cannot read this ant's tasks") && text.contains("took too long"), "{text}");
    assert!(!text.contains("no task is in hand") && !text.contains("holds no live attempt"), "{text}");
    assert_eq!(stores.read_calls(ReadKind::Queue) - before, 2);
    assert_eq!(stores.last(&task).await.unwrap().unwrap().wait, parked.wait);

    stores.fail_reads(ReadKind::Queue, "invalid queue entry", 1);
    let before = stores.read_calls(ReadKind::Queue);
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(!ok && text.contains("invalid queue entry"), "{text}");
    assert_eq!(stores.read_calls(ReadKind::Queue) - before, 1);

    let held = entry(&stores, "dev-a", &task).await.unwrap();
    stores.queue.put(&held.key(), b"not a queue entry".to_vec()).await.unwrap();
    let before = stores.read_calls(ReadKind::Queue);
    let (ok, text) = call(&client, "task_wait", serde_json::json!({"kind": "time", "deadline": "2h"})).await;
    assert!(!ok && text.contains("unreadable queue records"), "{text}");
    assert_eq!(stores.read_calls(ReadKind::Queue) - before, 1);
    assert_eq!(stores.last(&task).await.unwrap().unwrap().wait, parked.wait);
}

#[tokio::test]
async fn a_command_wait_requires_the_attempt_thread_and_leaves_an_existing_wait_unchanged() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-command-thread"), "dev-a", &server).await;
    let current = from_human();
    let original = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;

    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Run checks", "assignee": "me"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok, "{text}");
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-a", &task, &original.thread_id).await;

    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "time", "deadline": "1h", "task": task})).await;
    assert!(ok, "{text}");
    let before = stores.last(&task).await.unwrap().unwrap().wait;
    let command = serde_json::json!({"kind": "command", "on": "scripts/check.sh", "task": task});
    let (ok, text) = call(&client, "task_wait", command.clone()).await;
    assert!(!ok && text.contains(original.thread_id.as_str()), "{text}");
    assert_eq!(stores.last(&task).await.unwrap().unwrap().wait, before);

    let _original_turn = mcp.begin(&original);
    let (url, token) = http_server(&mcp, &original.thread_id);
    let client = http_client(&url, &token).await;
    let (ok, text) = call(&client, "task_wait", command).await;
    assert!(!ok && text.contains("does not track") && text.contains("`time` wait instead"), "{text}");
    assert_eq!(stores.last(&task).await.unwrap().unwrap().wait, before);
}

#[cfg(target_family = "unix")]
#[tokio::test]
async fn command_wait_rejects_untracked_work_at_the_call_but_accepts_a_live_session_command() {
    use std::time::Duration;

    use crate::pool::{Pool, SessionStore, fake};

    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-command-tracked"), "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Run checks", "assignee": "me"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok, "{text}");
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let (launch, _, _) = fake::launch();
    let pool = Arc::new(Pool::new(launch, SessionStore::memory(), 1, Duration::from_secs(60)));
    mcp.with_pool(&pool);
    let harness = pool.run(&current.thread_id, crate::harness::Prompt::new("start")).await.unwrap().harness;
    let running = crate::harness::native::current_process();
    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "command", "on": "/tmp/untracked.exit"})).await;
    assert!(!ok && text.contains("does not track") && text.contains("`time` wait instead"), "{text}");
    assert!(stores.last(&task).await.unwrap().unwrap().wait.is_none());

    let selected = pool.watch_background_from(
        &current.thread_id,
        harness,
        Some((std::slice::from_ref(&running), None)),
        |left| left,
        Arc::new(|_| {}),
    );
    assert_eq!(selected, Some(vec![running.clone()]));
    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "command", "on": format!("(pid {})", running.pid)}))
            .await;
    assert!(ok, "{text}");
    let before = stores.last(&task).await.unwrap().unwrap().wait;
    let (ok, text) =
        call(&client, "task_wait", serde_json::json!({"kind": "command", "on": "/tmp/untracked.exit"})).await;
    assert!(!ok && text.contains("`time` wait instead"), "{text}");
    assert_eq!(stores.last(&task).await.unwrap().unwrap().wait, before);
    assert_eq!(stores.last(&task).await.unwrap().unwrap().state, ants_proto::TaskState::Waiting);
    pool.shutdown().await;
}

#[tokio::test]
async fn wait_notices_open_the_task_thread_and_a_lead_can_supply_input_from_another_thread() {
    let Some(server) = NatsServer::start() else { return };
    let (nats, js) = bus_with_board(&server).await;
    let (sent, mut notices) = tokio::sync::mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |message| {
        sent.send(message).unwrap();
        Box::pin(async { Ok(()) })
    });
    let worker = task_tools(&home("tasks-input-worker"), "dev-b", &nats, &js, outbox).await;
    let lead =
        task_tools(&home("tasks-input-lead"), "dev-a", &nats, &js, Arc::new(|_| Box::pin(async { Ok(()) }))).await;
    let asker = Asker::local(nats, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let current = from_human();
    let _turn = worker.begin(&current);
    let (url, token) = http_server(&worker, &current.thread_id);
    let worker = http_client(&url, &token).await;
    let original = from_human();
    let _lead_turn = lead.begin(&original);
    let (url, token) = http_server(&lead, &original.thread_id);
    let lead = http_client(&url, &token).await;
    assert_ne!(original.thread_id, current.thread_id);

    let request = crate::tasks::keeper::tests::create(&Requester::Human(current.from.clone()), "Needs SVG", |d| {
        d.assignee = Some(Assignee::Ant { ant: user("dev-b") });
    });
    let (id, _) = applied(asker.ask(&request).await.unwrap());
    start_attempt(&asker, "dev-b", &id, &current.thread_id).await;
    let wait = |kind| serde_json::json!({"kind": kind, "on": current.from});
    let supply = |revision: Option<u64>| serde_json::json!({"action": "supply_input", "task": id, "input": "assets/icon.svg", "wait_revision": revision});

    let (ok, text) = call(&worker, "task_wait", wait("person")).await;
    assert!(ok && text.contains("Reply on task"), "{text}");
    let notice = notices.try_recv().unwrap();
    assert_eq!(notice.notice, Some(ants_proto::NoticeKind::TaskWaiting));
    assert_eq!((&notice.thread_id, &notice.to), (&current.thread_id, &current.from));
    assert!(!notice.text.contains("Supply input"), "a reply is not delegable");
    let (ok, text) = call(&lead, "task", supply(None)).await;
    assert!(!ok && text.contains("no delegable input wait"), "{text}");

    let (ok, text) = call(&worker, "task_wait", wait("input")).await;
    assert!(ok && text.contains("Supply input"), "{text}");
    let notice = notices.try_recv().unwrap();
    let task = stores.last(&id).await.unwrap().unwrap();
    let revision = task.input_wait().unwrap().revision.unwrap();
    assert_eq!(notice.thread_id, current.thread_id);
    assert!(notice.text.contains(&format!("supply-input {id} --wait-revision {revision}")));
    let (ok, text) = call(&lead, "task", supply(Some(revision))).await;
    assert!(ok && text.contains("resumes on the task thread"), "{text}");
    let history = stores.task(&id).await.unwrap().unwrap();
    assert_eq!(history.task.attempt, task.attempt);
    let last = &history.events.last().unwrap().1;
    assert_eq!(last.by, user("dev-a"));
    assert_eq!(last.change, TaskChange::InputSupplied { revision, input: "assets/icon.svg".to_owned() });
}

#[tokio::test]
async fn a_review_closed_as_done_gives_its_verdict_and_no_other_kind_does() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-verdict");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = async |kind: &str| {
        let args =
            serde_json::json!({"action": "create", "board": "sq", "title": "Look", "kind": kind, "assignee": "me"});
        let (_, text) = call(&client, "task", args).await;
        text["Created task ".len()..text.find(',').unwrap()].parse::<TaskId>().unwrap()
    };
    let plain = create("task").await;
    let review = create("review").await;
    start_attempt(&asker, "dev-a", &review, &current.thread_id).await;
    drop(turn);
    let _turn = mcp.begin_checked(&current).await.unwrap();

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "fine", "verdict": "maybe"})).await;
    assert!(!ok && text.contains("a verdict is approve or changes"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "fine"})).await;
    assert!(!ok && text.contains("carries its verdict, approve or changes"), "{text}");
    let failed = serde_json::json!({"reason": "fine", "resolution": "failed", "verdict": "changes"});
    let (ok, text) = call(&client, "task_done", failed).await;
    assert!(!ok && text.contains("it was not made and carries no verdict"), "{text}");
    let changes = serde_json::json!({"reason": "rename the module", "verdict": "changes"});
    let (ok, text) = call(&client, "task_done", changes).await;
    assert!(
        !ok && text.contains("requires a trail before development"),
        "a review's verdict waits for a trail: {text}"
    );
    let skip = serde_json::json!({"action": "no_trail", "reason": "read the diff"});
    let (ok, text) = call(&client, "task", skip).await;
    assert!(!ok && text.contains("run_trail(goal"), "a trusted review has no skip: {text}");
    link_run(&asker, &stores, &review, &current.thread_id).await;
    let changes = serde_json::json!({"reason": "rename the module", "verdict": "changes"});
    let (ok, text) = call(&client, "task_done", changes).await;
    assert_eq!(
        (ok, text),
        (true, format!("Task {review} is closed as done, asking for changes; its attempt has ended."))
    );
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": review.to_string()})).await;
    assert!(ok && text.contains("verdict: changes") && text.contains("closed done (changes): rename"), "{text}");
    assert!(text.contains("trail required; trail runs: run-1"), "{text}");

    let other = ThreadId::generate();
    start_attempt(&asker, "dev-a", &plain, &other).await;
    let args = serde_json::json!({"reason": "fine", "verdict": "approve", "task": plain.to_string()});
    let (ok, text) = call(&client, "task_done", args).await;
    assert!(!ok && text.contains("only a review carries a verdict"), "{text}");
}

#[tokio::test]
async fn a_pull_request_named_as_the_result_is_linked_and_one_named_by_none_is_the_task_s_own() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-result");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (_, text) = call(&client, "task", args).await;
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;

    let args = serde_json::json!({"kind": "pull_request", "result": true, "deadline": "2h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(!ok && text.starts_with("`result` names a pull request by its URL"), "{text}");
    let args =
        serde_json::json!({"kind": "pull_request", "on": "https://gitlab.com/o/r/-/merge_requests/3", "result": true});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(!ok && text.ends_with("so it cannot be the task's result"), "{text}");

    let pr = "https://dev.forge.test/o/r/pulls/7";
    let args = serde_json::json!({"kind": "pull_request", "on": pr, "result": true, "deadline": "2h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked, waiting on pull request {pr} until")), "{text}");
    let links = stores.task(&task).await.unwrap().unwrap().task.links;
    assert!(links.iter().any(|l| matches!(l, ants_proto::Link::PullRequest { url, .. } if url == pr)), "{links:?}");

    let parked = entry(&stores, "dev-a", &task).await.unwrap();
    let fired =
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("CI failed".to_owned()), answered_by: None };
    let mut request =
        TaskRequest::new(&Requester::Ant(user("dev-a")), TaskOp::Change { task: task.clone(), change: fired });
    request.fence = parked.fence;
    applied(asker.ask(&request).await.unwrap());
    let args = serde_json::json!({"kind": "pull_request", "deadline": "2h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked, waiting on its own pull request until")), "{text}");
    let links = stores.task(&task).await.unwrap().unwrap().task.links;
    assert_eq!(links.len(), 1, "linked once: {links:?}");
}

#[tokio::test]
async fn result_and_review_waits_link_an_announced_forge_page_once() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-forge-result");
    let (nats, js) = bus_with_board(&server).await;
    use crate::hub::{Finding, Object, Problem};
    crate::hub::apply(&js, &Finding { object: Object::ForgeState, problem: Problem::Missing }).await.unwrap();
    let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
    let now = chrono::Utc::now();
    let meta = serde_json::json!({"base_url":"https://hub.example","covered":now,"account":"quang"});
    let pull = serde_json::json!({
        "source":"s1", "at":now, "base_url":"https://hub.example", "repo":"quang/ants", "pull":80,
        "url":"https://hub.example/quang/ants#80", "head":"aaa1111", "state":"open", "blockers":[], "reviews":[],
        "author_member":"quang/dev-a", "last_pusher":"quang/dev-a",
    });
    for (key, value) in [("meta.s1", meta), ("pull.quang.ants.80", pull)] {
        kv.put(key, serde_json::to_vec(&value).unwrap().into()).await.unwrap();
    }
    let stores = Stores::open(&js, None).await.unwrap();
    let asker = Asker::local(nats, &js, None).await.unwrap();
    let keeping = crate::tasks::keeper::tests::announced(&asker, "https://hub.example");
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![ants_proto::ReviewRule {
        aspect: "code".to_owned(),
        by: Assignee::Ant { ant: user("dev-b") },
        alternate: None,
    }];
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (mcp, _sent) = start(&home).await;
    mcp.with_tasks(TaskAccess::new(stores.clone(), keeping));
    for review in [false, true] {
        let current = from_human();
        let _turn = mcp.begin(&current);
        let (url, token) = http_server(&mcp, &current.thread_id);
        let client = http_client(&url, &token).await;
        let args = serde_json::json!({"action":"create","board":"sq","title":"Forge page","assignee":"me"});
        let (_, text) = call(&client, "task", args).await;
        let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
        start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
        let wait = |page: &str| {
            if review {
                serde_json::json!({"kind":"review","pull_request":page,"on":"aaa1111"})
            } else {
                serde_json::json!({"kind":"pull_request","on":page,"result":true})
            }
        };
        let (ok, text) = call(&client, "task_wait", wait("https://elsewhere.example/quang/ants/pull/80")).await;
        assert!(!ok, "{text}");
        let stored = "https://hub.example/quang/ants#80";
        for page in ["https://hub.example/quang/ants/pull/80", "https://hub.example/quang/ants/pull/80#comment", stored]
        {
            let (ok, text) = call(&client, "task_wait", wait(page)).await;
            assert!(ok, "{text}");
            let saved = stores.task(&task).await.unwrap().unwrap().task;
            assert_eq!(
                saved.links,
                [ants_proto::Link::PullRequest { url: stored.into(), number: Some(80), merged: None }]
            );
            if review {
                let children = stores.descendants(&task).await.unwrap();
                assert_eq!(children[0].review.as_ref().unwrap().pull_request.as_deref(), Some(stored));
            } else {
                assert_eq!(saved.wait.unwrap().on.as_deref(), Some(stored));
            }
        }
    }
}

#[tokio::test]
async fn a_wait_on_review_links_the_pull_request_it_names_and_its_reviews_name_it() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-review");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![ants_proto::ReviewRule {
        aspect: "code".to_owned(),
        by: Assignee::Ant { ant: user("dev-b") },
        alternate: None,
    }];
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let mut tasks = Vec::new();
    for title in ["Parse dates", "Parse times"] {
        let args = serde_json::json!({"action": "create", "board": "sq", "title": title, "assignee": "me"});
        let (_, text) = call(&client, "task", args).await;
        tasks.push(text["Created task ".len()..text.find(',').unwrap()].parse::<TaskId>().unwrap());
    }
    start_attempt(&asker, "dev-a", &tasks[0], &current.thread_id).await;
    start_attempt(&asker, "dev-a", &tasks[1], &from_human().thread_id).await;

    let pr = "https://dev.forge.test/o/r/pulls/9";
    let args = serde_json::json!({"kind": "task", "on": tasks[1].to_string(), "pull_request": pr});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(!ok && text.starts_with("`pull_request` names the pull request of a wait on review"), "{text}");
    let args = serde_json::json!({"kind": "review", "on": "aaa1111", "pull_request": pr});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.ends_with(&format!("They review the pull request {pr}.")), "{text}");
    let links = stores.task(&tasks[0]).await.unwrap().unwrap().task.links;
    assert!(links.iter().any(|l| matches!(l, ants_proto::Link::PullRequest { url, .. } if url == pr)), "{links:?}");
    let reviews = stores.descendants(&tasks[0]).await.unwrap();
    assert_eq!(reviews.len(), 1, "{reviews:?}");
    assert_eq!(reviews[0].review.as_ref().unwrap().pull_request.as_deref(), Some(pr));
    let args = serde_json::json!({"action": "show", "task": reviews[0].id.to_string()});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok && text.contains(&format!("at the head aaa1111 in the pull request {pr}")), "{text}");

    let args = serde_json::json!({"kind": "review", "on": "bbb2222", "task": tasks[1].to_string()});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.contains("No pull request is linked to the task"), "{text}");
}

#[tokio::test]
async fn a_task_another_ant_asked_for_is_released_to_its_lead() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-release");
    let (mcp, asker, stores) = serving(&home, "dev-c", &server).await;
    let mut draft = TaskDraft::new("Review the parser", 2);
    draft.assignee = Some(Assignee::Ant { ant: user("dev-c") });
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
    let current = Envelope::new(ants_test_support::human(), user("dev-c"), "go");
    let _turn = mcp.begin(&current);
    start_attempt(&asker, "dev-c", &task, &current.thread_id).await;
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;

    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "no time this week"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is released to dev-a; its attempt has ended.")));
    assert!(entry(&stores, "dev-c", &task).await.is_none());
    assert_eq!(entry(&stores, "dev-a", &task).await.unwrap().reason, DueReason::Ready, "due to dev-b's lead");
}

#[tokio::test]
async fn an_untrusted_thread_reads_the_tasks_and_creates_only_into_triage() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-untrusted");
    let (mcp, _asker, stores) = serving(&home, "dev-b", &server).await;
    let hooked = Envelope::new(user("github"), user("dev-a"), "go").from_webhook();
    let _turn = mcp.begin(&hooked);
    let (url, token) = http_server(&mcp, &hooked.thread_id);
    let client = http_client(&url, &token).await;

    let (ok, text) = call(&client, "task", serde_json::json!({"action": "list", "board": "sq"})).await;
    assert_eq!((ok, text.as_str()), (true, "Board sq has no open task."));
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "assignee": "me"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(!ok && text.starts_with("this thread is untrusted"), "{text}");
    assert!(text.contains("leave out `assignee`, `parent` and `milestone`"), "{text}");
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "area": "rust"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok && text.contains("of untrusted origin: it waits in the triage of board sq's lead"), "{text}");
    let id: TaskId = text.split_whitespace().nth(2).unwrap().parse().unwrap();
    let created = stores.task(&id).await.unwrap().unwrap().task;
    assert!(created.in_triage() && created.origin == Some(hooked.thread_id.clone()), "{created:?}");
    assert!(entry(&stores, "backend", &id).await.is_none(), "due to no pool in triage");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": id.as_str()})).await;
    assert!(ok && text.contains(crate::tasks::note::UNTRUSTED_TEXT) && text.contains("triage"), "{text}");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "why", "task": id.as_str()})).await;
    assert!(ok && text.contains("untrusted origin and waits in the board lead's triage"), "{text}");
    let (ok, text) =
        call(&client, "task", serde_json::json!({"action": "note", "task": id.as_str(), "note": "x"})).await;
    assert!(!ok && text.starts_with("this thread is untrusted"), "{text}");
    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "?"})).await;
    assert!(!ok && text.starts_with("this thread is untrusted"), "{text}");
}

#[tokio::test]
async fn a_fresh_turn_after_automatic_attempt_loss_links_a_run_on_the_same_thread() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-restarted-trail"), "dev-a", &server).await;
    let (trails, _) = super::saving::conducting(&server).await;
    mcp.with_trails(trails);
    let current = from_human();
    let old_turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = create_on("sq", &crate::tasks::keeper::tests::human(), "Build after restart", |draft| {
        draft.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    });
    let (task, _) = applied(asker.ask(&create).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(old_turn);
    let old_turn = mcp.begin_checked(&current).await.unwrap();
    let old_fence = mcp.task_attempt(&current.thread_id).unwrap().fence;
    let script =
        serde_json::json!({"script": "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n"});
    let run = |text: &str| {
        text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse::<ants_proto::RunId>().unwrap()
    };
    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(ok && text.contains("It is linked"), "{text}");
    let old_run = run(&text);

    let op = TaskOp::Change { task: task.clone(), change: TaskChange::AttemptLost };
    let lost = TaskRequest { fence: Some(old_fence), ..TaskRequest::new(&Requester::Ant(user("dev-a")), op) };
    applied(asker.ask(&lost).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let fresh = stores.last(&task).await.unwrap().unwrap().attempt.unwrap();
    assert_ne!(fresh.fence, old_fence);
    assert_eq!(fresh.thread, current.thread_id);
    assert!(fresh.lacks_trail());
    assert!(!mcp.can_join_attempt(&current).await.unwrap());
    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(
        ok && text.contains("The run is not linked") && text.contains(&format!("attempt of fence {old_fence}")),
        "{text}"
    );
    let stale_run = run(&text);
    assert_ne!(stale_run, old_run);
    assert!(stores.last(&task).await.unwrap().unwrap().attempt.unwrap().lacks_trail());

    drop(old_turn);
    let _fresh_turn = mcp.begin_checked(&current).await.unwrap();
    assert_eq!(mcp.task_attempt(&current.thread_id).unwrap().fence, fresh.fence);
    assert!(mcp.can_join_attempt(&current).await.unwrap());
    let (ok, text) = call(&client, "run_trail", script).await;
    assert!(ok && text.contains("It is linked"), "{text}");
    let fresh_run = run(&text);
    assert_ne!(fresh_run, stale_run);
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "finished after restart"})).await;
    assert!(ok && text.contains("closed as done"), "{text}");
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.attempt.as_ref().unwrap().trail_runs.as_slice(), std::slice::from_ref(&fresh_run));
    let links = history
        .events
        .iter()
        .filter_map(|(_, e)| match &e.change {
            TaskChange::AttemptTrailRun { run } => Some((e.fence, run.clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(links, [(Some(old_fence), old_run), (Some(fresh.fence), fresh_run)]);
}

#[tokio::test]
async fn a_run_started_from_the_attempt_s_thread_is_linked_to_it_and_one_from_another_thread_is_not() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-trail-run");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let (trails, _) = super::saving::conducting(&server).await;
    mcp.with_trails(trails);
    let script =
        serde_json::json!({"script": "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n"});
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let elsewhere = from_human();
    let _other_turn = mcp.begin(&elsewhere);
    let (url, token) = http_server(&mcp, &elsewhere.thread_id);
    let other = http_client(&url, &token).await;
    let create = async |title: &str| {
        let args = serde_json::json!({"action": "create", "board": "sq", "title": title, "assignee": "me"});
        let (_, text) = call(&client, "task", args).await;
        text["Created task ".len()..text.find(',').unwrap()].parse::<TaskId>().unwrap()
    };
    let task = create("Parse dates").await;

    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(ok && !text.contains("linked"), "no attempt works on the thread yet: {text}");
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    assert!(!mcp.can_join_attempt(&current).await.unwrap(), "a turn without a task cannot take up a new attempt");
    drop(turn);
    let turn = mcp.begin_checked(&current).await.unwrap();
    assert!(mcp.can_join_attempt(&current).await.unwrap(), "the same attempt can take a steered message");
    let (ok, text) = call(&other, "run_trail", script.clone()).await;
    assert!(ok && !text.contains("linked"), "a run from another thread serves no attempt: {text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "parsed"})).await;
    assert!(!ok && text.contains("find_trails and run_trail"), "{text}");

    let goal = serde_json::json!({"goal": "parse the dates"});
    let (ok, text) = call(&client, "run_trail", goal).await;
    assert!(ok && text.contains(&format!("It is linked to the live attempt at task {task} on this thread")), "{text}");
    assert!(text.contains("It has no place yet"), "a goal start counts for the trail gate: {text}");
    let run: ants_proto::RunId = text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse().unwrap();
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert_eq!(attempt.trail_runs, vec![run]);
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "parsed"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is closed as done; its attempt has ended.")), "{text}");

    drop(turn);
    let turn = mcp.begin_checked(&current).await.unwrap();
    let task = create("Parse times").await;
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(turn);
    let _old_turn = mcp.begin_checked(&current).await.unwrap();
    let fence = entry(&stores, "dev-a", &task).await.unwrap().fence;
    let op = TaskOp::Change { task: task.clone(), change: TaskChange::AttemptLost };
    let lost = TaskRequest { fence, ..TaskRequest::new(&Requester::Ant(user("dev-a")), op) };
    applied(asker.ask(&lost).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    assert!(!mcp.can_join_attempt(&current).await.unwrap(), "a replacement attempt needs a new turn");

    let (ok, text) = call(&client, "run_trail", script).await;
    assert!(ok && text.starts_with("Started run "), "the run starts all the same: {text}");
    let unlinked = format!("The run is not linked to the attempt at task {task}");
    assert!(text.contains(&unlinked) && text.contains("Run run_trail again from the live attempt"), "{text}");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "no_trail", "reason": "one-off"})).await;
    assert!(!ok && text.contains("no_trail is not an option"), "{text}");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "no_trail"})).await;
    assert!(!ok && text.contains("no_trail is not an option"), "refused first, not for the missing reason: {text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "parsed", "resolution": "failed"})).await;
    assert!(!ok && text.contains("has ended meanwhile"), "{text}");
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert!(attempt.lacks_trail(), "{attempt:?}");
}

#[tokio::test]
async fn waited_trail_answers_ask_for_a_live_task_declaration_but_other_threads_need_no_reply() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, _) = serving(&home("tasks-waited-trail-rating"), "dev-a", &server).await;
    let (trails, _) = super::saving::conducting_waited(&server).await;
    mcp.with_trails(trails.clone());
    let serving = tokio::spawn(async move { trails.serve().await });
    let current = from_human();
    let ordinary = from_human();
    let _ordinary = mcp.begin(&ordinary);
    let (url, token) = http_server(&mcp, &ordinary.thread_id);
    let other = http_client(&url, &token).await;
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = create_on("sq", &crate::tasks::keeper::tests::human(), "Rate a trail", |draft| {
        draft.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    });
    let (task, _) = applied(asker.ask(&create).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(_turn);
    let turn = mcp.begin_checked(&current).await.unwrap();
    let script = "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n";
    let waited = serde_json::json!({"script": script, "wait": true});
    let (ok, text) = call(&client, "run_trail", waited.clone()).await;
    assert!(ok && text.contains("is done."), "{text}");
    assert!(
        text.contains("After rating, declare where the task stands: task_done, task_wait or task_release."),
        "{text}"
    );
    assert!(text.contains("complete is not a task declaration"), "{text}");
    assert!(!text.contains("nothing needs a reply"), "{text}");
    let (ok, text) = call(&other, "run_trail", waited.clone()).await;
    assert!(ok && text.contains("is done."), "{text}");
    assert!(text.contains("After rating, end the turn with complete: nothing needs a reply."), "{text}");
    assert!(!text.contains("task_done"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "finished"})).await;
    assert!(ok, "{text}");
    drop(turn);
    let _turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "run_trail", waited).await;
    assert!(ok && text.contains("is done."), "{text}");
    assert!(text.contains("After rating, end the turn with complete: nothing needs a reply."), "{text}");
    assert!(!text.contains("task_done"), "{text}");
    serving.abort();
}

#[tokio::test]
async fn waited_trail_results_and_errors_survive_an_unreadable_task_lookup() {
    use crate::tasks::tests::ReadKind;

    let Some(server) = NatsServer::start() else { return };
    let (mcp, _, _) = serving(&home("tasks-waited-trail-unreadable"), "dev-a", &server).await;
    let (trails, js) = super::saving::conducting_waited(&server).await;
    let lookup = Stores::open(&js, None).await.unwrap();
    trails.with_tasks(lookup.clone());
    mcp.with_trails(trails.clone());
    let serving = tokio::spawn(async move { trails.serve().await });
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    for (script, end, value) in
        [("'the-result'", "is done.", "the-result"), ("raise ValueError('the-error')", "failed.", "the-error")]
    {
        let reads = lookup.read_calls(ReadKind::Queue);
        lookup.fail_reads(ReadKind::Queue, "probe: queue unavailable", 1);
        let args = serde_json::json!({
            "script": format!("meta = {{\"name\": \"t\", \"description\": \"a test\", \"phases\": []}}\n{script}\n"),
            "wait": true,
        });
        let (ok, text) = call(&client, "run_trail", args).await;
        assert!(ok && text.contains(end) && text.contains(value), "{text}");
        assert!(!text.contains("probe:"), "{text}");
        let run = text.strip_prefix("Run ").unwrap().split_once(' ').unwrap().0;
        assert!(text.contains(&format!("rate_trail(run: \"{run}\"")), "{text}");
        assert!(text.contains("After rating, declare where the task stands (task_done, task_wait or task_release) if this thread holds one; otherwise end the turn with complete."), "{text}");
        assert!(!text.contains("nothing needs a reply"), "{text}");
        assert_eq!(lookup.read_calls(ReadKind::Queue), reads + 1);
    }
    serving.abort();
}

#[tokio::test]
async fn a_reopened_review_links_a_fresh_turn_s_run_on_its_reused_thread_not_an_old_turn_s() {
    use ants_proto::{ReviewVerdict, TaskState};

    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-reopened-review"), "dev-a", &server).await;
    let (trails, _) = super::saving::conducting(&server).await;
    mcp.with_trails(trails);
    let current = from_human();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let create = create_on("sq", &crate::tasks::keeper::tests::human(), "Review the parser", |draft| {
        draft.kind = ants_proto::TaskKind::Review;
        draft.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    });
    let (task, _) = applied(asker.ask(&create).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let old_turn = mcp.begin_checked(&current).await.unwrap();
    let old_fence = mcp.task_attempt(&current.thread_id).unwrap().fence;
    let script =
        serde_json::json!({"script": "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n"});
    let run = |text: &str| {
        text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse::<ants_proto::RunId>().unwrap()
    };
    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(ok && text.contains("It is linked"), "{text}");
    let old_run = run(&text);
    let (ok, text) =
        call(&client, "task_done", serde_json::json!({"reason": "rename the module", "verdict": "changes"})).await;
    assert!(ok && text.contains("asking for changes"), "{text}");
    let closed = stores.task(&task).await.unwrap().unwrap();
    assert_eq!((closed.task.state, closed.task.verdict), (TaskState::Done, Some(ReviewVerdict::Changes)));
    assert_eq!(closed.task.attempt.as_ref().unwrap().trail_runs, std::slice::from_ref(&old_run));

    let reopen = TaskOp::Change { task: task.clone(), change: TaskChange::Reopened { reason: Some("recheck".into()) } };
    applied(asker.ask(&TaskRequest::new(&crate::tasks::keeper::tests::human(), reopen)).await.unwrap());
    let reopened = stores.task(&task).await.unwrap().unwrap();
    assert_eq!((reopened.task.state, reopened.task.verdict), (TaskState::Open, None));
    assert_eq!(reopened.task.attempt.as_ref().unwrap().trail_runs, std::slice::from_ref(&old_run));
    assert!(
        reopened
            .events
            .iter()
            .any(|(_, e)| matches!(            &e.change, TaskChange::Closed { verdict: Some(ReviewVerdict::Changes), .. } if e.fence == Some(old_fence)))
    );
    assert!(
        !mcp.can_join_attempt(&current).await.unwrap(),
        "the old turn cannot join the reopened task before a replacement starts"
    );
    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(
        ok && text.contains("The run is not linked")
            && text.contains("Run run_trail again from the live attempt")
            && !text.contains("fresh turn"),
        "without a replacement there is no fresh turn to take up: {text}"
    );

    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let fresh = stores.last(&task).await.unwrap().unwrap().attempt.unwrap();
    assert_ne!(fresh.fence, old_fence);
    assert_eq!(fresh.thread, current.thread_id);
    assert!(fresh.lacks_trail());
    assert!(!mcp.can_join_attempt(&current).await.unwrap(), "the old turn cannot join the replacement");
    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(
        ok && text.contains("The run is not linked") && text.contains(&format!("attempt of fence {old_fence}")),
        "{text}"
    );
    assert!(
        text.contains(&format!("live attempt of fence {}", fresh.fence))
            && text.contains("Let this turn finish, then call run_trail from a fresh turn on this thread"),
        "a stale turn must tell how to recover without retrying it: {text}"
    );
    let stale_run = run(&text);
    assert_ne!(stale_run, old_run);
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "old turn", "verdict": "approve"})).await;
    assert!(!ok && text.contains("has ended meanwhile"), "{text}");
    assert!(stores.last(&task).await.unwrap().unwrap().attempt.unwrap().lacks_trail());

    drop(old_turn);
    let _fresh_turn = mcp.begin_checked(&current).await.unwrap();
    assert_eq!(mcp.task_attempt(&current.thread_id).unwrap().fence, fresh.fence);
    assert!(mcp.can_join_attempt(&current).await.unwrap());
    let (ok, text) = call(&client, "run_trail", script).await;
    assert!(ok && text.contains("It is linked"), "{text}");
    let fresh_run = run(&text);
    assert_ne!(fresh_run, stale_run);
    let (ok, text) =
        call(&client, "task_done", serde_json::json!({"reason": "looks good", "verdict": "approve"})).await;
    assert!(ok && text.contains("approving the work"), "{text}");
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.verdict, Some(ReviewVerdict::Approve));
    assert_eq!(history.task.attempt.unwrap().trail_runs, std::slice::from_ref(&fresh_run));
    assert_eq!(
        history
            .events
            .iter()
            .filter_map(|(_, e)| match &e.change {
                TaskChange::AttemptTrailRun { run } => Some((e.fence, run.clone())),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [(Some(old_fence), old_run), (Some(fresh.fence), fresh_run)]
    );
}

/// A POST of `body` to `{url}/gate`, the path answering agy's `PreToolUse` hook, with `auth` as its Authorization
/// header: the status and the body of the answer.
async fn gate_post(url: &str, auth: Option<&str>, body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (host, path) = url.strip_prefix("http://").unwrap().split_once('/').unwrap();
    let auth = auth.map_or_default(|token| format!("Authorization: Bearer {token}\r\n"));
    let request = format!(
        "POST /{path}/gate HTTP/1.1\r\nHost: {host}\r\n{auth}Content-Type: application/json\r\n\
         Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned())
}

#[tokio::test]
async fn the_gate_path_answers_agy_s_hook_from_the_attempt_s_gate_of_the_thread_its_token_names() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, _stores) = serving(&home("tasks-agy-gate"), "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let mut draft = TaskDraft::new("Edit", 2);
    draft.untrusted = true;
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
    let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
    let op = TaskOp::Change { task: task.clone(), change: assign };
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
    let hook = |tool: &str| {
        serde_json::json!({"conversationId": "c", "rootConversationId": "c",
            "toolCall": {"id": "1", "name": tool, "args": {}}})
        .to_string()
    };
    let decision = async |tool: &str| {
        let (status, body) = gate_post(&url, Some(&token), &hook(tool)).await;
        assert_eq!(status, 200, "{body}");
        serde_json::from_str::<serde_json::Value>(&body).unwrap()
    };

    assert_eq!(decision("run_command").await["decision"], "allow", "no attempt, no gate");
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let _turn = mcp.begin_checked(&current).await.unwrap();
    assert_eq!(decision("read_file").await["decision"], "allow");
    let held = decision("run_command").await;
    assert_eq!(held["decision"], "deny", "{held}");
    assert!(held["reason"].as_str().unwrap().contains("requires a trail before development"), "{held}");
    assert_eq!(decision("write_file").await["decision"], "deny");

    let (status, _) = gate_post(&url, Some("not-the-token"), &hook("read_file")).await;
    assert_eq!(status, 401, "a bad token is refused");
    let (status, _) = gate_post(&url, None, &hook("read_file")).await;
    assert_eq!(status, 401, "no token is refused");

    let (ok, text) = call(&client, "task", serde_json::json!({"action": "no_trail", "reason": "one-off"})).await;
    assert!(ok, "{text}");
    assert_eq!(decision("run_command").await["decision"], "allow", "the gate is open once no_trail is recorded");
}

/// Closing a task credits the runs linked to its attempt on the trail map with its outcome, over the conductor's own
/// rating of them, whenever that comes.
#[tokio::test]
async fn closing_a_task_credits_the_runs_linked_to_its_attempt_with_its_outcome_on_the_trail_map() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-trail-credit");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let (trails, js) = super::saving::conducting(&server).await;
    mcp.with_trails(trails.clone());
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let current = from_human();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    // Closes a task whose attempt has a run of the saved trail `parse` linked, as `resolution`: that run.
    let close = async |resolution: &str| {
        let create =
            TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: TaskDraft::new("Parse dates", 2) };
        let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
        let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
        let op = TaskOp::Change { task: task.clone(), change: assign };
        applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
        start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
        let _turn = mcp.begin_checked(&current).await.unwrap();
        let fence = entry(&stores, "dev-a", &task).await.unwrap().fence;
        let done = RunState::Done { result: serde_json::json!(1) };
        let run = ants_test_support::trail_run(&user("dev-a"), Some("parse"), done, chrono::Utc::now());
        runs.put(run.key(), serde_json::to_vec(&run).unwrap().into()).await.unwrap();
        trails.map().put_move(&ants_proto::MapMove::of(&run, 0).unwrap()).await.unwrap();
        let op = TaskOp::Change { task: task.clone(), change: TaskChange::AttemptTrailRun { run: run.run.clone() } };
        let mut request = TaskRequest::new(&Requester::Ant(user("dev-a")), op);
        request.fence = fence;
        request.thread_id = Some(current.thread_id.clone());
        applied(asker.ask(&request).await.unwrap());
        let (ok, text) =
            call(&client, "task_done", serde_json::json!({"reason": "parsed", "resolution": resolution})).await;
        assert!(ok, "{text}");
        (task, run)
    };
    let credited = async |run: &ants_proto::TrailRun| {
        let credit = trails.map().own_credit(&run.run).await.unwrap().expect("a credit");
        (credit.outcome, credit.source, credit.task, credit.why)
    };
    let (task, worked) = close("done").await;
    let why = Some(format!("task {task} closed as worked: parsed"));
    let task_credit = (RatingOutcome::Worked, CreditSource::Task, Some("Parse dates".to_owned()), why);
    assert_eq!(credited(&worked).await, task_credit);
    let rated = trails.credit(&worked, RatingOutcome::Failed, CreditSource::Own, Some("parse"), Some("no")).await;
    assert_eq!(rated, Ok(false), "the conductor's own rating weighs less than its task's outcome");
    assert_eq!(credited(&worked).await, task_credit);

    let (_, failed) = close("failed").await;
    assert_eq!(credited(&failed).await.0, RatingOutcome::Failed);
    // The map as stored: no trail parse is saved, so searches would leave its edges out.
    let edges = trails.map().read(chrono::Utc::now()).await.unwrap().edges_from(None, None);
    assert_eq!(edges.len(), 1, "{edges:?}");
    let summary = &edges[0];
    assert_eq!((summary.runs, summary.credits.worked, summary.credits.failed), (2, 2.0, 2.0));
}

#[tokio::test]
async fn closing_a_task_suggests_saving_the_script_that_was_its_trail_when_it_worked_and_is_not_saved() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-trail-unsaved");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let (trails, js) = super::saving::conducting(&server).await;
    mcp.with_trails(trails);
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let current = from_human();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let untrusted = std::cell::Cell::new(false);
    // Closes a task whose attempt has a run of each of `ran` linked, a saved trail's or an inline script's, so ended.
    let close = async |ran: &[(Option<&str>, RunState)], resolution: &str, started: chrono::DateTime<chrono::Utc>| {
        let mut draft = TaskDraft::new("Parse dates", 2);
        draft.untrusted = untrusted.get();
        let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
        let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
        let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
        let op = TaskOp::Change { task: task.clone(), change: assign };
        applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
        start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
        let _turn = mcp.begin_checked(&current).await.unwrap();
        let fence = entry(&stores, "dev-a", &task).await.unwrap().fence;
        let mut last = None;
        for (trail, state) in ran {
            let run = ants_test_support::trail_run(&user("dev-a"), *trail, state.clone(), started);
            runs.put(run.key(), serde_json::to_vec(&run).unwrap().into()).await.unwrap();
            let change = TaskChange::AttemptTrailRun { run: run.run.clone() };
            let op = TaskOp::Change { task: task.clone(), change };
            let mut request = TaskRequest::new(&Requester::Ant(user("dev-a")), op);
            request.fence = fence;
            request.thread_id = Some(current.thread_id.clone());
            applied(asker.ask(&request).await.unwrap());
            last = Some(run.run);
        }
        let args = serde_json::json!({"reason": "parsed", "resolution": resolution});
        let (ok, text) = call(&client, "task_done", args).await;
        let closed = format!("Task {task} is closed as {resolution}; its attempt has ended.");
        assert!(ok, "{text}");
        (text.strip_prefix(&closed).unwrap_or_else(|| panic!("{text}")).to_owned(), last.unwrap())
    };
    let done = || RunState::Done { result: serde_json::json!(1) };
    let failed = || RunState::Failed { error: "no".to_owned(), limit: None, stopped: None };

    let (added, run) = close(&[(None, failed()), (None, done())], "done", chrono::Utc::now()).await;
    assert!(added.starts_with(&format!("\nIts trail, run {run}, ran a script that is not saved.")), "{added}");
    assert!(added.contains(&format!("save_trail(run: \"{run}\", name: …)")), "{added}");
    for (ran, resolution, why) in [
        (vec![(None, done())], "failed", "the task failed"),
        (vec![(None, failed())], "done", "no run ended done"),
        (vec![(Some("parse"), done()), (None, done())], "done", "a saved trail was run"),
    ] {
        assert_eq!(close(&ran, resolution, chrono::Utc::now()).await.0, "", "{why}");
    }

    let started = chrono::Utc::now();
    let script = "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n";
    let turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": "other", "script": script})).await;
    assert!(ok, "{text}");
    drop(turn);
    assert_eq!(close(&[(None, done())], "done", started).await.0, "", "the ant saved a trail since the run started");
    let (added, _) = close(&[(None, done())], "done", chrono::Utc::now()).await;
    assert_ne!(added, "", "a trail saved before the run started is of other work");

    untrusted.set(true);
    assert_eq!(close(&[(None, done())], "done", chrono::Utc::now()).await.0, "", "a task of untrusted origin");
    untrusted.set(false);

    let script = script.replace("a test", "Parse dates");
    let turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": "parse-dates", "script": script})).await;
    assert!(ok, "{text}");
    drop(turn);
    let (added, _) = close(&[(None, done())], "done", chrono::Utc::now()).await;
    assert_ne!(added, "", "a trail not rated yet serves no such tasks");
    let rating = ants_proto::TrailRating {
        trail: "parse-dates".parse().unwrap(),
        conductor: user("dev-a"),
        run: ants_proto::RunId::generate(),
        outcome: ants_proto::RatingOutcome::Worked,
        task: "Parse dates".to_owned(),
        why: "Parsed them.".to_owned(),
        script: ants_proto::script_sha256(&script),
        untrusted: false,
        at: chrono::Utc::now(),
    };
    crate::trail::Ratings::new(&js, None, user("dev-a")).await.unwrap().put(&rating).await.unwrap();
    let (added, _) = close(&[(None, done())], "done", chrono::Utc::now()).await;
    assert_eq!(added, "", "a saved trail serves such tasks");
}

#[tokio::test]
async fn an_attempt_at_a_task_of_untrusted_origin_runs_only_saved_trails_as_untrusted_runs() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-trail-untrusted");
    let (mcp, asker, _stores) = serving(&home, "dev-a", &server).await;
    let (trails, _) = super::saving::conducting(&server).await;
    mcp.with_trails(trails.clone());
    let script = "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n";
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": "count", "script": script})).await;
    assert!(ok, "{text}");
    let run_of = |text: &str| -> ants_proto::RunId {
        text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse().unwrap()
    };

    let mut draft = TaskDraft::new("Triage the issue", 2);
    draft.untrusted = true;
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
    let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
    let op = TaskOp::Change { task: task.clone(), change: assign };
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(turn);
    let _turn = mcp.begin_checked(&current).await.unwrap();

    let (ok, text) = call(&client, "run_trail", serde_json::json!({"script": script})).await;
    let why =
        format!("this thread works on task {task}, of untrusted origin: a run started from this thread runs only");
    assert!(!ok && text.contains(&why) && text.contains("find_trails") && text.contains("no_trail"), "{text}");
    let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": "other", "script": script})).await;
    assert!(!ok && text.contains("it works or worked on a task of untrusted origin"), "{text}");

    let (ok, text) = call(&client, "run_trail", serde_json::json!({"name": "count"})).await;
    assert!(ok && text.contains("It runs untrusted, its steps narrowed as a webhook's thread is"), "{text}");
    assert!(text.contains(&format!("It is linked to the live attempt at task {task}")), "{text}");
    let header = trails.run(&run_of(&text)).await.unwrap().unwrap();
    let untrusted = Origin { by: Starter::Webhook { user: user("dev-b") }, channel: None };
    assert_eq!(header.origin, untrusted, "the task's creator, standing for the text it passed on");
    assert!(!header.origin.trusted(), "its steps are narrowed as a webhook's thread is");

    let elsewhere = from_human();
    let other_turn = mcp.begin(&elsewhere);
    let (url, token) = http_server(&mcp, &elsewhere.thread_id);
    let other = http_client(&url, &token).await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (_, text) = call(&other, "task", args).await;
    let trusted: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-a", &trusted, &elsewhere.thread_id).await;
    drop(other_turn);
    let _other_turn = mcp.begin_checked(&elsewhere).await.unwrap();
    let (ok, text) = call(&other, "run_trail", serde_json::json!({"script": script})).await;
    assert!(ok && !text.contains("untrusted"), "a trusted task's attempt runs a script as before: {text}");
    assert!(text.contains(&format!("It is linked to the live attempt at task {trusted}")), "{text}");
    let header = trails.run(&run_of(&text)).await.unwrap().unwrap();
    assert_eq!(header.origin.by, Starter::Human { user: ants_test_support::human() });
}

#[tokio::test]
async fn an_untrusted_task_s_own_run_notices_leave_its_thread_trusted_for_its_declarations() {
    use crate::provider::origins::OriginStore;

    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-own-run-notices");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let (tx, mut sent) = tokio::sync::mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |message| {
        let _ = tx.send(message);
        Box::pin(async { Ok(()) })
    });
    let (trails, _) = super::saving::conducting_with_outbox(&server, outbox).await;
    trails.with_tasks(stores.clone());
    mcp.with_trails(trails.clone());
    let origins = OriginStore::memory();
    mcp.with_origins(origins.clone());
    let mut draft = TaskDraft::new("Triage the issue", 2);
    draft.untrusted = true;
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
    let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
    let op = TaskOp::Change { task: task.clone(), change: assign };
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op.clone())).await.unwrap());
    let current = from_human();
    mcp.settle_origin(&current, None).await.unwrap();
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let turn = mcp.begin_checked(&current).await.unwrap();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let (ok, text) = call(&client, "run_trail", serde_json::json!({"goal": "Find a saved trail"})).await;
    assert!(ok && text.contains("It runs untrusted"), "{text}");
    let run = text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse().unwrap();
    let driving = tokio::spawn({
        let trails = trails.clone();
        async move { trails.serve().await }
    });
    let navigator = tokio::time::timeout(std::time::Duration::from_secs(5), sent.recv()).await.unwrap().unwrap();
    assert!(navigator.navigates.as_ref().is_some_and(|wake| wake.run == run));
    assert_eq!(navigator.allow, None);
    assert_eq!(navigator.thread_id, current.thread_id);
    assert!(trails.run(&run).await.unwrap().unwrap().untrusted_task);
    drop(turn);
    mcp.settle_origin(&navigator, None).await.unwrap();
    let turn = mcp.begin_checked(&navigator).await.unwrap();
    assert_eq!(mcp.origin(&current.thread_id).unwrap().by, Starter::Human { user: ants_test_support::human() });
    let (ok, text) = call(&client, "task_wait", serde_json::json!({"kind": "time", "deadline": "1h"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked")), "{text}");
    let (ok, text) =
        call(&client, "task", serde_json::json!({"action": "note", "task": task, "note": "refused"})).await;
    assert!(!ok && text.contains("this thread works on task") && text.contains("untrusted origin"), "{text}");
    let (ok, text) = call(&client, "navigate", serde_json::json!({"action": "finish", "reason": "done"})).await;
    assert!(ok, "{text}");
    let invitation = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let message = sent.recv().await.unwrap();
            if message.rating_of.as_ref() == Some(&run) {
                break message;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(invitation.allow, None);
    assert!(invitation.text.contains("declare where the task stands: task_done, task_wait or task_release"));
    drop(turn);
    mcp.settle_origin(&invitation, None).await.unwrap();
    let turn = mcp.begin_checked(&invitation).await.unwrap();
    assert_eq!(mcp.origin(&current.thread_id).unwrap().by, Starter::Human { user: ants_test_support::human() });
    let (ok, text) =
        call(&client, "task", serde_json::json!({"action": "note", "task": task, "note": "refused"})).await;
    assert!(!ok && text.contains("untrusted origin"), "{text}");
    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "not mine"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is released")), "{text}");
    let stored = origins.get(&current.thread_id).await.unwrap().unwrap();
    assert_eq!(stored.origin.by, Starter::Human { user: ants_test_support::human() });
    drop(turn);
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let _turn = mcp.begin_checked(&current).await.unwrap();
    let link = TaskOp::Change { task: task.clone(), change: TaskChange::AttemptTrailRun { run } };
    let request = TaskRequest {
        fence: entry(&stores, "dev-a", &task).await.unwrap().fence,
        thread_id: Some(current.thread_id.clone()),
        ..TaskRequest::new(&Requester::Ant(user("dev-a")), link)
    };
    applied(asker.ask(&request).await.unwrap());
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "triaged"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is closed as done")), "{text}");
    driving.abort();
    let _ = driving.await;
}

#[tokio::test]
async fn an_untrusted_task_run_s_child_narrows_its_fresh_thread_at_its_invitation() {
    use crate::provider::origins::OriginStore;

    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-child-run-notice");
    let (mcp, asker, _) = serving(&home, "dev-a", &server).await;
    let (tx, mut sent) = tokio::sync::mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |message| {
        let _ = tx.send(message);
        Box::pin(async { Ok(()) })
    });
    let (trails, _) = super::saving::conducting_with_outbox(&server, outbox).await;
    mcp.with_trails(trails.clone());
    let origins = OriginStore::memory();
    mcp.with_origins(origins.clone());
    let current = from_human();
    mcp.settle_origin(&current, None).await.unwrap();
    let turn = mcp.begin_checked(&current).await.unwrap();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    for (name, body) in [("parent", "await trail(\"child\")"), ("child", "1")] {
        let script = format!("meta = {{\"name\": \"{name}\", \"description\": \"{name}\", \"phases\": []}}\n{body}\n");
        let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": name, "script": script})).await;
        assert!(ok, "{text}");
    }
    let mut draft = TaskDraft::new("Triage the issue", 2);
    draft.untrusted = true;
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
    let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
    let op = TaskOp::Change { task: task.clone(), change: assign };
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    drop(turn);
    let _turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "run_trail", serde_json::json!({"name": "parent"})).await;
    assert!(ok && text.contains("It runs untrusted"), "{text}");
    let parent = text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse().unwrap();
    let driving = tokio::spawn({
        let trails = trails.clone();
        async move { trails.serve().await }
    });
    let invitation = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let message = sent.recv().await.unwrap();
            let Some(child) = &message.rating_of else { continue };
            if *child != parent {
                break message;
            }
        }
    })
    .await
    .unwrap();
    let child = invitation.rating_of.as_ref().unwrap();
    let header = trails.run(child).await.unwrap().unwrap();
    assert_eq!(header.parent.as_ref().unwrap().run, parent);
    assert_eq!(header.thread, invitation.thread_id);
    assert_ne!(header.thread, current.thread_id);
    assert!(!header.untrusted_task);
    assert_eq!(header.origin.by, Starter::Webhook { user: user("dev-b") });
    assert_eq!(invitation.allow, Some(ants_proto::WEBHOOK_ALLOW.map(str::to_owned).to_vec()));
    assert!(origins.get(&header.thread).await.unwrap().is_none());
    mcp.settle_origin(&invitation, None).await.unwrap();
    assert_eq!(origins.get(&header.thread).await.unwrap().unwrap().origin.by, Starter::Webhook { user: user("dev-a") });
    assert_eq!(
        origins.get(&current.thread_id).await.unwrap().unwrap().origin.by,
        Starter::Human { user: ants_test_support::human() }
    );
    driving.abort();
    let _ = driving.await;
}

#[tokio::test]
async fn a_different_colony_navigator_is_narrowed_even_for_an_untrusted_task_run() {
    use crate::trail::StartRun;

    let Some(server) = NatsServer::start() else { return };
    let (tx, mut sent) = tokio::sync::mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |message| {
        let _ = tx.send(message);
        Box::pin(async { Ok(()) })
    });
    let (trails, _) = super::saving::conducting_with_navigator(&server, outbox, user("nav")).await;
    let thread = ThreadId::generate();
    let run = trails
        .start(StartRun {
            trail: ants_proto::TrailSource::Goal("Find a saved trail".to_owned()),
            args: serde_json::Value::Null,
            owner: Some(ants_test_support::human()),
            origin: Origin { by: Starter::Webhook { user: user("dev-b") }, channel: None },
            untrusted_task: true,
            thread: thread.clone(),
            limits: ants_proto::TrailLimits::default(),
            spends_from: None,
            work_branch: None,
        })
        .await
        .unwrap();
    let driving = tokio::spawn({
        let trails = trails.clone();
        async move { trails.serve().await }
    });
    let wake = tokio::time::timeout(std::time::Duration::from_secs(10), sent.recv()).await.unwrap().unwrap();
    assert_eq!(wake.to, user("nav"));
    assert_eq!(wake.thread_id, thread);
    assert_eq!(wake.navigates.as_ref().unwrap().run, run);
    assert_eq!(wake.allow, Some(ants_proto::WEBHOOK_ALLOW.map(str::to_owned).to_vec()));
    driving.abort();
    let _ = driving.await;
}

#[tokio::test]
async fn an_attempt_at_a_task_of_untrusted_origin_creates_only_into_triage_and_changes_only_its_own_task() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-attempt-untrusted");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    mcp.with_teams(super::teams::memory_teams(super::teams::forest(), false).0);
    let current = from_human();
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let elsewhere = from_human();
    let other_turn = mcp.begin(&elsewhere);
    let (url, token) = http_server(&mcp, &elsewhere.thread_id);
    let other = http_client(&url, &token).await;
    let untrusted_task = async |title: &str| {
        let mut draft = TaskDraft::new(title, 2);
        draft.untrusted = true;
        let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
        let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
        let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
        let op = TaskOp::Change { task: task.clone(), change: assign };
        applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
        task
    };
    let created =
        |text: &str| -> TaskId { text.split_whitespace().nth(2).unwrap().trim_end_matches(',').parse().unwrap() };
    let task = untrusted_task("Triage the issue").await;
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let turn = mcp.begin_checked(&current).await.unwrap();
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (ok, text) = call(&other, "task", args).await;
    assert!(ok && text.ends_with(", assigned to dev-a."), "another thread is trusted as before: {text}");
    let trusted = created(&text);
    start_attempt(&asker, "dev-a", &trusted, &elsewhere.thread_id).await;
    drop(other_turn);
    let _other_turn = mcp.begin_checked(&elsewhere).await.unwrap();
    let skip = serde_json::json!({"action": "no_trail", "reason": "no saved trail serves"});
    let (ok, text) = call(&client, "task", skip.clone()).await;
    assert!(ok && text.contains("Recorded no_trail"), "{text}");
    let skip_record = stores.last(&task).await.unwrap().unwrap().attempt.unwrap().no_trail.unwrap();
    assert!(skip_record.untrusted);
    let why = format!("this thread works on task {task}, of untrusted origin");

    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "assignee": "me"});
    let (ok, text) = call(&client, "task", args).await;
    let triage = format!("{why}, so a task created from it goes to the board lead's triage: leave out `assignee`");
    assert!(!ok && text.starts_with(&triage), "{text}");
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "area": "rust"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok && text.contains("of untrusted origin: it waits in the triage of board sq's lead"), "{text}");
    let injected = stores.task(&created(&text)).await.unwrap().unwrap().task;
    assert!(injected.untrusted && injected.in_triage(), "as from a webhook's thread: {injected:?}");
    assert_eq!(injected.origin, Some(current.thread_id.clone()));
    assert!(entry(&stores, "backend", &injected.id).await.is_none(), "due to no pool in triage");

    let refused = format!("{why}, so this thread is untrusted: tasks are only created from it");
    for args in [
        serde_json::json!({"action": "note", "task": task.as_str(), "note": "x"}),
        serde_json::json!({"action": "note", "task": trusted.as_str(), "note": "x"}),
        serde_json::json!({"action": "add_reference", "task": task, "label": "x", "url": "https://example.com"}),
        serde_json::json!({"action": "remove_reference", "task": trusted, "url": "https://example.com"}),
        serde_json::json!({"action": "assign", "task": trusted.as_str(), "assignee": "dev-b"}),
    ] {
        let (ok, text) = call(&client, "task", args).await;
        assert!(!ok && text.starts_with(&refused) && text.contains("task_wait, task_done or task_release"), "{text}");
    }
    let args = serde_json::json!({"reason": "done", "task": trusted.as_str()});
    let (ok, text) = call(&client, "task_done", args).await;
    assert!(!ok && text.starts_with(&refused), "another task's declaration is another change: {text}");
    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "?", "task": trusted.as_str()})).await;
    assert!(!ok && text.starts_with(&refused), "{text}");
    let (ok, text) = call(&client, "manage_team", serde_json::json!({"team": "backend", "add": ["dev-d"]})).await;
    let teams = format!("{why}, so this thread is untrusted: teams are changed only from trusted threads");
    assert_eq!((ok, text), (false, teams));
    let (ok, text) = call(&client, "manage_team", serde_json::json!({"team": "backend"})).await;
    assert!(ok && text.contains("team backend (lead dev-a)"), "showing a team needs no trust: {text}");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": trusted.as_str()})).await;
    assert!(ok && text.starts_with(&format!("Task {trusted}: Parse dates")), "reads need no trust: {text}");

    let (ok, text) = call(&client, "task_wait", serde_json::json!({"kind": "time", "deadline": "1h"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked")), "its own wait: {text}");
    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "not mine"})).await;
    assert!(ok && text.starts_with(&format!("Task {task} is released")), "its own release: {text}");
    drop(turn);
    let again = untrusted_task("Triage another").await;
    start_attempt(&asker, "dev-a", &again, &current.thread_id).await;
    let _turn = mcp.begin_checked(&current).await.unwrap();
    let (ok, text) = call(&client, "task", skip).await;
    assert!(ok, "{text}");
    let args = serde_json::json!({"reason": "triaged", "task": again.as_str()});
    let (ok, text) = call(&client, "task_done", args).await;
    assert_eq!((ok, text), (true, format!("Task {again} is closed as done; its attempt has ended.")));

    let (ok, text) = call(&other, "task", serde_json::json!({"action": "no_trail", "reason": "a test"})).await;
    assert!(!ok && text.contains("find_trails") && text.contains("run_trail with a script"), "{text}");
    link_run(&asker, &stores, &trusted, &elsewhere.thread_id).await;
    let note = serde_json::json!({"action": "note", "task": trusted.as_str(), "note": "x"});
    let (ok, text) = call(&other, "task", note).await;
    assert!(ok, "a trusted task's attempt changes the tasks as before: {text}");
    let (ok, text) = call(&other, "manage_team", serde_json::json!({"team": "backend", "add": ["dev-d"]})).await;
    assert!(ok && text.starts_with("Changed team backend"), "{text}");
    let (ok, text) = call(&other, "task_done", serde_json::json!({"reason": "parsed"})).await;
    assert_eq!((ok, text), (true, format!("Task {trusted} is closed as done; its attempt has ended.")));
}

#[tokio::test]
async fn a_thread_woken_for_a_task_of_untrusted_origin_stays_untrusted_once_the_attempt_ended() {
    use crate::provider::origins::OriginStore;
    let script = "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n";
    for (end, args) in [
        ("task_done", serde_json::json!({"reason": "triaged"})),
        ("task_release", serde_json::json!({"reason": "not mine"})),
    ] {
        let Some(server) = NatsServer::start() else { return };
        let home = home(&format!("tasks-ended-untrusted-{end}"));
        let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
        let (trails, js) = super::saving::conducting(&server).await;
        let origins = OriginStore::memory();
        mcp.with_origins(origins.clone());
        mcp.with_trails(trails.clone());
        let mut draft = TaskDraft::new("Triage the issue", 2);
        draft.untrusted = true;
        let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
        let (task, _) = applied(asker.ask(&TaskRequest::new(&Requester::Ant(user("dev-b")), create)).await.unwrap());
        let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: user("dev-a") }) };
        let op = TaskOp::Change { task: task.clone(), change: assign };
        applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());

        let fence_of = async || entry(&stores, "dev-a", &task).await.unwrap().fence.unwrap();
        let mut wake = Envelope::new(user("dev-a"), user("dev-a"), "[ants] Task").woken_by(crate::provider::ANTS);
        start_attempt(&asker, "dev-a", &task, &wake.thread_id).await;
        wake = wake.waking(crate::tasks::dispatch::start_wake_id(&task, fence_of().await));
        mcp.settle_origin(&wake, None).await.unwrap();
        let turn = mcp.begin_checked(&wake).await.unwrap();
        let (url, token) = http_server(&mcp, &wake.thread_id);
        let client = http_client(&url, &token).await;
        if end == "task_done" {
            let skip = serde_json::json!({"action": "no_trail", "reason": "no saved trail serves"});
            let (ok, text) = call(&client, "task", skip).await;
            assert!(ok, "{text}");
        }
        let (ok, text) = call(&client, end, args).await;
        assert!(ok, "{end}: {text}");

        let refused = async |client: &_, when: &str| {
            let worked = format!("this thread worked on task {task}, of untrusted origin");
            let create = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "assignee": "me"});
            let (ok, text) = call(client, "task", create).await;
            assert!(
                !ok && (text.starts_with(&worked) || text.contains("the task attempt is no longer live")),
                "{end}, {when}: {text}"
            );
            let (ok, text) = call(client, "run_trail", serde_json::json!({"script": script})).await;
            assert!(!ok && text.starts_with(&worked), "{end}, {when}: {text}");
            let (ok, text) = call(client, "save_trail", serde_json::json!({"name": "other", "script": script})).await;
            assert!(!ok && text.starts_with("this thread is untrusted"), "{end}, {when}: {text}");
        };
        refused(&client, "in the same turn").await;

        drop((turn, client, mcp));
        let (mcp, _sent) = start(&home).await;
        mcp.with_tasks(TaskAccess::local(stores.clone(), js.client(), js.clone(), None));
        mcp.with_origins(origins);
        mcp.with_trails(trails.clone());
        let mut human = from_human();
        human.thread_id = wake.thread_id.clone();
        mcp.settle_origin(&human, None).await.unwrap();
        let _turn = mcp.begin_checked(&human).await.unwrap();
        let (url, token) = http_server(&mcp, &human.thread_id);
        refused(&http_client(&url, &token).await, "in a human's turn after a restart").await;
    }
}

#[tokio::test]
async fn a_thread_whose_attempt_cannot_be_read_is_untrusted_but_still_declares() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-attempt-unread");
    let (mcp, _asker, stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let now = chrono::Utc::now();
    let phantom = TaskDue {
        task: "sq-zzzz".parse().unwrap(),
        holder: Assignee::Ant { ant: user("dev-a") },
        reason: DueReason::Running,
        priority: 2,
        created_at: now,
        kind: Default::default(),
        area: None,
        thread: Some(current.thread_id.clone()),
        since: now,
        fence: Some(1),
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    // The keeper rebuilds the queue as it opens, at the first change asked, dropping the entry: put it back each time.
    let put = async || stores.queue.put(phantom.key(), serde_json::to_vec(&phantom).unwrap()).await.unwrap();

    put().await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(ok && text.contains("of untrusted origin: it waits in the triage"), "failing closed: {text}");
    let id: TaskId = text.split_whitespace().nth(2).unwrap().parse().unwrap();
    put().await;
    let (ok, text) =
        call(&client, "task", serde_json::json!({"action": "note", "task": id.as_str(), "note": "x"})).await;
    let unread = "whether this thread works on a task of untrusted origin cannot be read (there is no task sq-zzzz";
    assert!(!ok && text.starts_with(unread), "{text}");
    put().await;
    let (ok, text) = call(&client, "task_release", serde_json::json!({"reason": "?"})).await;
    assert!(!ok && !text.contains("untrusted"), "its own declaration reaches the keeper all the same: {text}");
}

#[tokio::test]
async fn show_lists_the_open_questions_the_ant_asked_on_the_task_s_threads_whatever_the_task_waits_on() {
    use ants_proto::{Pick, Question, WaitSpec};

    let Some(server) = NatsServer::start() else { return };
    let (nats, js) = bus_with_board(&server).await;
    crate::bus::ensure_stream(&js).await.unwrap();
    let ant = user("dev-b");
    let colony: Colony = Arc::new(|| Box::pin(async { Ok(Vec::new()) }));
    let outbox: Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
    let humans = Registry::new(ants_test_support::human());
    let home = home("tasks-questions");
    let mcp = Mcp::start(ant.clone(), &home, outbox, colony, Arc::<MemoryNotes>::default(), humans.clone(), None)
        .await
        .unwrap();
    let reads = QuestionReads {
        js: js.clone(),
        ant: ant.clone(),
        reading: crate::stream::reading::Reading::daemon(false),
        humans,
        behalf: crate::people::behalf::Records::new(js.clone(), None, None),
    };
    let stores = Stores::open(&js, None).await.unwrap();
    mcp.with_tasks(TaskAccess::local(stores.clone(), nats.clone(), js.clone(), None).asking(reads));
    let asker = Asker::local(nats, &js, None).await.unwrap();
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;

    let request = crate::tasks::keeper::tests::create(&Requester::Human(current.from.clone()), "Pick a color", |d| {
        d.assignee = Some(Assignee::Ant { ant: ant.clone() });
    });
    let (id, _) = applied(asker.ask(&request).await.unwrap());
    let attempt = ThreadId::generate();
    start_attempt(&asker, "dev-b", &id, &attempt).await;
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Time,
        on: None,
        deadline: chrono::Utc::now() + chrono::Duration::hours(2),
    };
    let waiting = TaskChange::WaitSet { wait };
    let mut request =
        TaskRequest::new(&Requester::Ant(ant.clone()), TaskOp::Change { task: id.clone(), change: waiting });
    request.fence = entry(&stores, "dev-b", &id).await.unwrap().fence;
    request.thread_id = Some(attempt.clone());
    applied(asker.ask(&request).await.unwrap());

    let show = serde_json::json!({"action": "show", "task": id});
    let (ok, text) = call(&client, "task", show.clone()).await;
    assert!(ok && !text.contains("open question"), "{text}");

    let choices = ["red".to_owned(), "blue".to_owned()];
    let question = Question::new("Which color?", &choices, false).unwrap();
    let asked = Envelope::asking(attempt.clone(), ant.clone(), ants_test_support::human(), question.clone());
    crate::bus::publish_json(&js, asked.subject(), &asked, None).await.unwrap();
    let elsewhere = Envelope::asking(ThreadId::generate(), ant.clone(), ants_test_support::human(), question);
    crate::bus::publish_json(&js, elsewhere.subject(), &elsewhere, None).await.unwrap();
    let (ok, text) = call(&client, "task", show.clone()).await;
    let line = format!(
        "\nopen question: message {} to {} on thread {attempt}, no answer read yet: Which color?\n",
        asked.id,
        ants_test_support::human()
    );
    assert!(ok && text.contains(&line), "{text}");
    assert!(text.contains("\nwait: the time "), "the wait is shown too: {text}");
    assert_eq!(text.matches("open question").count(), 1, "the question on another thread is not the task's: {text}");

    let mut forged = Envelope::answering(&asked, user("dev-c"), vec![Pick::option(1)]).unwrap();
    forged.on_behalf_of = Some(ants_test_support::human());
    crate::bus::publish_json(&js, forged.subject(), &forged, None).await.unwrap();
    let (ok, text) = call(&client, "task", show.clone()).await;
    assert!(ok && text.contains(&line), "an answer on behalf of a human nobody verified closes nothing: {text}");

    let picked = Envelope::answering(&asked, ants_test_support::human(), vec![Pick::option(1)]).unwrap();
    crate::bus::publish_json(&js, picked.subject(), &picked, None).await.unwrap();
    let (ok, text) = call(&client, "task", show).await;
    assert!(ok && !text.contains("open question"), "an answered question is not open: {text}");
}

/// A task of `ant` with a live attempt on `current`'s thread, a trail run linked, and the pull request `pr` linked as
/// its result.
async fn task_with_result(
    asker: &Asker,
    stores: &Stores,
    client: &Client,
    ant: &str,
    current: &Envelope,
    pr: &str,
) -> TaskId {
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (_, text) = call(client, "task", args).await;
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(asker, ant, &task, &current.thread_id).await;
    let fence = entry(stores, ant, &task).await.unwrap().fence;
    let run = TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() };
    let request = TaskRequest {
        fence,
        thread_id: Some(current.thread_id.clone()),
        ..TaskRequest::new(&Requester::Ant(user(ant)), TaskOp::Change { task: task.clone(), change: run })
    };
    applied(asker.ask(&request).await.unwrap());
    let link = TaskChange::Linked { link: crate::tasks::waits::checker::pull_request::link(pr) };
    let request = TaskRequest {
        fence,
        ..TaskRequest::new(&Requester::Ant(user(ant)), TaskOp::Change { task: task.clone(), change: link })
    };
    applied(asker.ask(&request).await.unwrap());
    task
}

#[tokio::test]
async fn task_done_waits_on_the_bus_for_a_result_linked_before_announcement() {
    let Some(server) = NatsServer::start() else { return };
    let (nats, js) = bus_with_board(&server).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let asker = Asker::local(nats.clone(), &js, None).await.unwrap();
    let keeping = crate::tasks::keeper::tests::announced(&asker, "https://hub.example");
    let tasks = TaskAccess::new(stores.clone(), keeping);
    let outbox: Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
    let mcp = task_tools_with_access(&home("tasks-before-announcement"), "dev-b", tasks, outbox).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let page = "https://hub.example/quang/ants/pulls/7";
    let earlier = Asker::local(nats, &js, None).await.unwrap();
    let task = task_with_result(&earlier, &stores, &client, "dev-b", &current, page).await;
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason":"ready"})).await;
    assert!(ok, "{text}");
    let now = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(now.unlanded_result(), Some(page));
    assert_eq!(now.links.len(), 1);
    assert_eq!(now.wait.unwrap().on.as_deref(), Some("https://hub.example/quang/ants#7"));
}

#[tokio::test]
async fn task_done_on_a_task_whose_result_pull_request_has_not_landed_waits_on_it_instead() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-unlanded"), "dev-b", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let pr = "https://dev.forge.test/o/r/pulls/7";
    let task = task_with_result(&asker, &stores, &client, "dev-b", &current, pr).await;

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "PR opened"})).await;
    assert!(ok && text.starts_with(&format!("Not closed: the result of the task, pull request {pr}")), "{text}");
    assert!(text.contains(&format!("Task {task} is parked, waiting on pull request {pr} until")), "{text}");
    let held = entry(&stores, "dev-b", &task).await.unwrap();
    assert_eq!((held.reason, held.wait.map(|w| w.kind)), (DueReason::Parked, Some(WaitKind::PullRequest)));
    let (ok, shown) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    assert!(ok && shown.contains(&format!("task_done done, waiting for {pr} to land: PR opened")), "{shown}");
    let now = stores.task(&task).await.unwrap().unwrap().task;
    assert!(!now.state.is_closed(), "{:?}", now.state);

    // A failed close is no claim of the work done: it closes.
    let failed = serde_json::json!({"reason": "PR closed, abandoned", "resolution": "failed"});
    let (ok, text) = call(&client, "task_done", failed).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as failed; its attempt has ended.")));
}

#[tokio::test]
async fn task_done_closes_a_task_whose_result_pull_request_recorded_its_merge() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-landed"), "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let pr = "https://dev.forge.test/o/r/pulls/8";
    let task = task_with_result(&asker, &stores, &client, "dev-a", &current, pr).await;
    let fence = entry(&stores, "dev-a", &task).await.unwrap().fence;
    let merged = ants_proto::MergedPull { head: None, merge: Some("abc123".to_owned()) };
    let link = ants_proto::Link::PullRequest { url: pr.to_owned(), number: Some(8), merged: Some(merged) };
    let request = TaskRequest {
        fence,
        ..TaskRequest::new(
            &Requester::Ant(user("dev-a")),
            TaskOp::Change { task: task.clone(), change: TaskChange::Linked { link } },
        )
    };
    applied(asker.ask(&request).await.unwrap());

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "merged"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as done; its attempt has ended.")));
}

#[tokio::test]
async fn a_lead_closes_a_task_whose_result_pull_request_has_not_landed_as_an_override() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-override"), "boss", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let pr = "https://dev.forge.test/o/r/pulls/9";
    let task = task_with_result(&asker, &stores, &client, "boss", &current, pr).await;

    let (ok, text) = call(
        &client,
        "task",
        serde_json::json!({"action":"abandon","task":task.to_string(),"reason":"explicitly abandoned"}),
    )
    .await;
    assert!(ok, "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "carried by #12"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as done; its attempt has ended.")));
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    let said = format!("override: result pull request {pr} not landed; carried by #12");
    assert!(ok && text.contains(&format!("closed done: {said}")), "{text}");
}

#[tokio::test]
async fn task_done_without_the_trail_an_attempt_needs_is_refused_before_it_could_wait_on_the_result() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, asker, stores) = serving(&home("tasks-unlanded-trail"), "dev-b", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (_, text) = call(&client, "task", args).await;
    let task: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-b", &task, &current.thread_id).await;
    let fence = entry(&stores, "dev-b", &task).await.unwrap().fence;
    let link = TaskChange::Linked {
        link: crate::tasks::waits::checker::pull_request::link("https://dev.forge.test/o/r/pulls/5"),
    };
    let op = TaskOp::Change { task: task.clone(), change: link };
    let request = TaskRequest { fence, ..TaskRequest::new(&Requester::Ant(user("dev-b")), op) };
    applied(asker.ask(&request).await.unwrap());

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "PR opened"})).await;
    assert!(!ok && text.contains("find_trails and run_trail") && text.contains("no_trail"), "{text}");
    let held = entry(&stores, "dev-b", &task).await.unwrap();
    assert_eq!(held.reason, DueReason::Running, "no wait was set");
}

#[tokio::test]
async fn restart_interrupts_a_stuck_tool_and_the_next_turn_can_read_tasks() {
    let Some(server) = NatsServer::start() else { return };
    let (bus, js) = bus_with_board(&server).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let signal = started.clone();
    let outbox: Outbox = Arc::new(move |_| {
        signal.notify_one();
        Box::pin(std::future::pending())
    });
    let home = home("restart");
    let mcp = task_tools(&home, "dev-a", &bus, &js, outbox).await;
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let stuck = call(&client, "send_message", serde_json::json!({"to":"dev-b","text":"hi"}));
    let restart = async {
        started.notified().await;
        mcp.tool_interruption(&current.thread_id).unwrap().send_replace(true);
    };
    let ((ok, text), ()) =
        tokio::time::timeout(std::time::Duration::from_secs(5), async { tokio::join!(stuck, restart) }).await.unwrap();
    assert!(!ok && text.contains("Prompt interrupted"), "{text}");
    drop(turn);
    let _next = mcp.begin(&current);
    let (ok, text) = call(&client, "task", serde_json::json!({"action":"list","board":"sq"})).await;
    assert!(ok, "{text}");
}

#[tokio::test]
async fn shutdown_interrupts_a_tool_even_after_its_turn_dropped() {
    let Some(server) = NatsServer::start() else { return };
    let (bus, js) = bus_with_board(&server).await;
    let (started, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |_| {
        let (running, dropped) = tokio::sync::oneshot::channel::<()>();
        started.send(dropped).unwrap();
        Box::pin(async move {
            let _running = running;
            std::future::pending().await
        })
    });
    let home = home("reload");
    let mcp = task_tools(&home, "dev-a", &bus, &js, outbox).await;
    let current = from_human();
    let turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let request = CallToolRequestParams::new("send_message")
        .with_arguments(serde_json::from_value(serde_json::json!({"to":"dev-b","text":"hi"})).unwrap());
    let shutdown = async {
        let dropped = calls.recv().await.unwrap();
        drop(turn);
        mcp.shutdown();
        assert!(dropped.await.is_err());
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (reply, ()) = tokio::join!(client.call_tool(request), shutdown);
        assert!(reply.is_err() || reply.unwrap().is_error == Some(true));
    })
    .await
    .unwrap();
}
