//! The task tools against a keeper of the daemon's own on a throwaway bus: `task` creates, lists and shows tasks,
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
//! untrusted run, while a trusted task's attempt runs a script as any trusted thread does.

use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    Assignee, DueReason, Requester, TaskChange, TaskDraft, TaskDue, TaskId, TaskOp, TaskOutcome, TaskRequest,
    WaitOutcome,
};
use ants_test_support::NatsServer;

use super::*;
use crate::tasks::Stores;
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::bus_with_board;

/// An MCP server for `ant` serving the task tools on `server`'s bus, with an asker of its own for the test, and the
/// stores.
async fn serving(home: &Path, ant: &str, server: &NatsServer) -> (Mcp, Asker, Stores) {
    let (client, js) = bus_with_board(server).await;
    let outbox: Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
    let colony: Colony = Arc::new(|| Box::pin(async { Ok(Vec::new()) }));
    let humans = Registry::new(ants_test_support::human());
    let mcp = Mcp::start(user(ant), home, outbox, colony, Arc::<MemoryNotes>::default(), humans, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    mcp.with_tasks(TaskAccess::local(stores.clone(), client.clone(), js.clone(), None));
    let asker = Asker::local(client, &js, None).await.unwrap();
    (mcp, asker, stores)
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
    };
    let request = TaskRequest::new(&Requester::Ant(user(ant)), TaskOp::Change { task: task.clone(), change: started });
    applied(asker.ask(&request).await.unwrap());
}

async fn entry(stores: &Stores, holder: &str, task: &TaskId) -> Option<TaskDue> {
    stores.due(&user(holder)).await.unwrap().into_iter().find(|d| d.task == *task)
}

#[tokio::test]
async fn the_task_in_hand_is_parked_on_a_wait_then_closed_from_its_thread() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-hand");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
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
    let pr = "https://forge.example/pr/7";
    let args = serde_json::json!({"kind": "pull_request", "on": pr, "deadline": "2h"});
    let (ok, text) = call(&client, "task_wait", args).await;
    assert!(ok && text.starts_with(&format!("Task {task} is parked, waiting on pull request {pr} until")), "{text}");
    let parked = entry(&stores, "dev-a", &task).await.unwrap();
    assert_eq!(parked.reason, DueReason::Parked);

    let fired = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None };
    let mut request =
        TaskRequest::new(&Requester::Ant(user("dev-a")), TaskOp::Change { task: task.clone(), change: fired });
    request.fence = parked.fence;
    applied(asker.ask(&request).await.unwrap());
    assert_eq!(entry(&stores, "dev-a", &task).await.unwrap().reason, DueReason::WaitFired);

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "merged as #7"})).await;
    assert!(!ok && text.contains("find_trails, then run_trail") && text.contains("no_trail"), "{text}");
    let run = TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    let mut request =
        TaskRequest::new(&Requester::Ant(user("dev-a")), TaskOp::Change { task: task.clone(), change: run });
    request.fence = parked.fence;
    applied(asker.ask(&request).await.unwrap());
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    assert!(ok && text.contains("trail required; trail runs: run-7"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "merged as #7"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as done; its attempt has ended.")));
    assert!(entry(&stores, "dev-a", &task).await.is_none(), "nothing held or due");
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": task.to_string()})).await;
    assert!(ok && text.contains("reason: merged as #7") && text.contains("closed done: merged as #7"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "again", "task": task.to_string()})).await;
    assert!(!ok && text.starts_with(&format!("dev-a holds no live attempt at task {task}")), "{text}");
}

#[tokio::test]
async fn a_review_closed_as_done_gives_its_verdict_and_no_other_kind_does() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-verdict");
    let (mcp, asker, _stores) = serving(&home, "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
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

    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "fine", "verdict": "maybe"})).await;
    assert!(!ok && text.contains("a verdict is approve or changes"), "{text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "fine"})).await;
    assert!(!ok && text.contains("carries its verdict, approve or changes"), "{text}");
    let failed = serde_json::json!({"reason": "fine", "resolution": "failed", "verdict": "changes"});
    let (ok, text) = call(&client, "task_done", failed).await;
    assert!(!ok && text.contains("it was not made and carries no verdict"), "{text}");
    let changes = serde_json::json!({"reason": "rename the module", "verdict": "changes"});
    let (ok, text) = call(&client, "task_done", changes).await;
    assert!(!ok && text.contains("uses a trail before task_done done"), "a review's verdict waits for a trail: {text}");
    let changes = serde_json::json!({"reason": "rename the module", "verdict": "changes", "no_trail": "read the diff"});
    let (ok, text) = call(&client, "task_done", changes).await;
    assert_eq!(
        (ok, text),
        (true, format!("Task {review} is closed as done, asking for changes; its attempt has ended."))
    );
    let (ok, text) = call(&client, "task", serde_json::json!({"action": "show", "task": review.to_string()})).await;
    assert!(ok && text.contains("verdict: changes") && text.contains("closed done (changes): rename"), "{text}");
    assert!(text.contains("trail required; no trail: read the diff"), "{text}");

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
    let fired = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("CI failed".to_owned()) };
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
async fn a_wait_on_review_links_the_pull_request_it_names_and_its_reviews_name_it() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-review");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ants_proto::ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: user("dev-b") } }];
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
    assert!(text.contains("leave out `assignee` and `parent`"), "{text}");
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
async fn a_run_started_from_the_attempt_s_thread_is_linked_to_it_and_one_from_another_thread_is_not() {
    let Some(server) = NatsServer::start() else { return };
    let home = home("tasks-trail-run");
    let (mcp, asker, stores) = serving(&home, "dev-a", &server).await;
    let (trails, _) = super::saving::conducting(&server).await;
    mcp.with_trails(trails);
    let script =
        serde_json::json!({"script": "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\n1\n"});
    let current = from_human();
    let _turn = mcp.begin(&current);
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
    let (ok, text) = call(&other, "run_trail", script.clone()).await;
    assert!(ok && !text.contains("linked"), "a run from another thread serves no attempt: {text}");
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "parsed"})).await;
    assert!(!ok && text.contains("find_trails, then run_trail"), "{text}");

    let (ok, text) = call(&client, "run_trail", script.clone()).await;
    assert!(ok && text.contains(&format!("It is linked to the live attempt at task {task} on this thread")), "{text}");
    let run: ants_proto::RunId = text.strip_prefix("Started run ").unwrap().split_once(' ').unwrap().0.parse().unwrap();
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert_eq!(attempt.trail_runs, vec![run]);
    let (ok, text) = call(&client, "task_done", serde_json::json!({"reason": "parsed"})).await;
    assert_eq!((ok, text), (true, format!("Task {task} is closed as done; its attempt has ended.")));

    let task = create("Parse times").await;
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;
    let mut due = entry(&stores, "dev-a", &task).await.unwrap();
    due.fence = due.fence.map(|fence| fence + 1);
    stores.queue.put(due.key(), serde_json::to_vec(&due).unwrap()).await.unwrap();
    let (ok, text) = call(&client, "run_trail", script).await;
    assert!(ok && text.starts_with("Started run "), "the run starts all the same: {text}");
    let unlinked = format!("The run is not linked to a task attempt: linking it to the attempt at task {task} failed");
    assert!(text.contains(&unlinked) && text.contains("run_trail again, or give task_done no_trail"), "{text}");
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert!(attempt.trail_runs.is_empty(), "{attempt:?}");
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
    let _turn = mcp.begin(&current);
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
    let assign = TaskChange::Assigned { to: Some(Assignee::Ant { ant: user("dev-a") }) };
    let op = TaskOp::Change { task: task.clone(), change: assign };
    applied(asker.ask(&TaskRequest::new(&Requester::Human(ants_test_support::human()), op)).await.unwrap());
    start_attempt(&asker, "dev-a", &task, &current.thread_id).await;

    let (ok, text) = call(&client, "run_trail", serde_json::json!({"script": script})).await;
    let why =
        format!("this thread works on task {task}, of untrusted origin: a run started from this thread runs only");
    assert!(!ok && text.contains(&why) && text.contains("find_trails") && text.contains("no_trail"), "{text}");
    let (ok, text) = call(&client, "save_trail", serde_json::json!({"name": "other", "script": script})).await;
    assert!(!ok && text.contains("it works on a task of untrusted origin"), "{text}");

    let (ok, text) = call(&client, "run_trail", serde_json::json!({"name": "count"})).await;
    assert!(ok && text.contains("It runs untrusted, its steps narrowed as a webhook's thread is"), "{text}");
    assert!(text.contains(&format!("It is linked to the live attempt at task {task}")), "{text}");
    let header = trails.run(&run_of(&text)).await.unwrap().unwrap();
    let untrusted = Origin { by: Starter::Webhook { user: user("dev-b") }, channel: None };
    assert_eq!(header.origin, untrusted, "the task's creator, standing for the text it passed on");
    assert!(!header.origin.trusted(), "its steps are narrowed as a webhook's thread is");

    let elsewhere = from_human();
    let _other_turn = mcp.begin(&elsewhere);
    let (url, token) = http_server(&mcp, &elsewhere.thread_id);
    let other = http_client(&url, &token).await;
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "assignee": "me"});
    let (_, text) = call(&other, "task", args).await;
    let trusted: TaskId = text["Created task ".len()..text.find(',').unwrap()].parse().unwrap();
    start_attempt(&asker, "dev-a", &trusted, &elsewhere.thread_id).await;
    let (ok, text) = call(&other, "run_trail", serde_json::json!({"script": script})).await;
    assert!(ok && !text.contains("untrusted"), "a trusted task's attempt runs a script as before: {text}");
    assert!(text.contains(&format!("It is linked to the live attempt at task {trusted}")), "{text}");
    let header = trails.run(&run_of(&text)).await.unwrap().unwrap();
    assert_eq!(header.origin.by, Starter::Human { user: ants_test_support::human() });
}
