//! The `milestone` tool and the `task` tool's milestone actions against a keeper of the daemon's own on a throwaway
//! bus: the tool is listed with its schema and only its reads run before a trail; the keeper decides who acts for a
//! board, a member refused where its lead creates, scopes, previews and removes; a removal under a stale digest is
//! refused with what changed and how to preview again, and goes through under the new preview's; reads answer the
//! shared snapshot as JSON and deny what is not found without saying more; `task create` scopes the task it creates,
//! `task why` adds the keeper's rank and `task close` closes a duplicate; an untrusted thread reads and changes nothing.

use super::*;
use crate::mcp::tasks::milestone::{ACTIONS, READS};
use crate::tasks::gate::before_trail;

/// The tool's answer as JSON, the call asserted to succeed.
async fn answered(client: &Client, args: serde_json::Value) -> serde_json::Value {
    let (ok, text) = call(client, "milestone", args).await;
    assert!(ok, "{text}");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

#[tokio::test]
async fn the_tool_is_listed_with_its_schema_and_only_its_reads_run_before_a_trail() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, _asker, _stores) = serving(&home("milestones-schema"), "dev-a", &server).await;
    let current = from_human();
    let _turn = mcp.begin(&current);
    let (url, token) = http_server(&mcp, &current.thread_id);
    let client = http_client(&url, &token).await;
    let tools = client.list_all_tools().await.unwrap();
    let tool = tools.iter().find(|t| t.name == "milestone").expect("the milestone tool is listed");
    let properties = tool.input_schema["properties"].as_object().unwrap();
    for field in ["action", "milestone", "board", "tasks", "preview_digest", "request_exclusion", "kind", "then"] {
        assert!(properties.contains_key(field), "no {field} in {properties:?}");
    }
    let task = tools.iter().find(|t| t.name == "task").unwrap();
    for field in ["milestone", "duplicate_of", "removal_preview_digest", "request_exclusion"] {
        assert!(task.input_schema["properties"].get(field).is_some(), "task takes no {field}");
    }
    for action in ACTIONS {
        assert_eq!(before_trail("milestone", Some(action)), READS.contains(action), "{action}");
        for word in ["publish", "deploy", "tag", "release"] {
            assert!(!action.contains(word), "{action} would {word}");
        }
    }
}

#[tokio::test]
async fn a_lead_changes_its_board_s_milestones_a_member_is_refused_and_a_stale_removal_is_previewed_again() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let outbox: Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
    let lead = task_tools(&home("milestones-lead"), "dev-a", &client, &js, outbox.clone()).await;
    let member = task_tools(&home("milestones-member"), "dev-b", &client, &js, outbox).await;
    let current = from_human();
    let _lead_turn = lead.begin(&current);
    let _member_turn = member.begin(&current);
    let (url, token) = http_server(&lead, &current.thread_id);
    let lead = http_client(&url, &token).await;
    let (url, token) = http_server(&member, &current.thread_id);
    let member = http_client(&url, &token).await;
    let stores = Stores::open(&js, None).await.unwrap();

    let create = serde_json::json!({"action": "create", "name": "Dates", "board": "sq", "release_version": "1.0.0"});
    let (ok, text) = call(&member, "milestone", create.clone()).await;
    assert!(!ok && text.contains("dev-b may not"), "{text}");
    let created = answered(&lead, create).await;
    assert_eq!(created["outcome"], "milestone_applied", "{created}");
    let m = created["milestone"].as_str().unwrap().to_owned();

    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Parse dates", "milestone": m});
    let (ok, text) = call(&lead, "task", args).await;
    assert!(ok && text.contains(&format!("It is in the scope of milestone {m}")), "{text}");
    let task: TaskId = text.split_whitespace().nth(2).unwrap().trim_end_matches(',').parse().unwrap();
    let (ok, text) = call(&lead, "task", serde_json::json!({"action": "why", "task": task})).await;
    assert!(ok && text.contains("due: the board focuses on none"), "{text}");

    let shown = answered(&lead, serde_json::json!({"action": "show", "milestone": m})).await;
    assert_eq!(shown["outcome"], "milestone", "{shown}");
    assert!(shown.to_string().contains(task.as_str()), "{shown}");
    let listed = answered(&lead, serde_json::json!({"action": "list", "board": "sq"})).await;
    assert_eq!(listed["outcome"], "milestones", "{listed}");
    assert!(listed.to_string().contains(&m), "{listed}");
    let (ok, text) = call(&member, "milestone", serde_json::json!({"action": "show", "milestone": "ms-none"})).await;
    assert_eq!((ok, text.as_str()), (false, "milestone ms-none not found"));

    let preview = serde_json::json!({"action": "removal_preview", "milestone": m, "tasks": [task]});
    let previewed = answered(&lead, preview.clone()).await;
    assert_eq!(previewed["outcome"], "removal_preview", "{previewed}");
    let digest = previewed["preview_digest"].as_str().unwrap().to_owned();
    let remove = |digest: &str| {
        serde_json::json!({"action": "remove", "milestone": m, "tasks": [task], "reason": "later",
                           "preview_digest": digest})
    };
    let (ok, text) = call(&member, "milestone", remove(&digest)).await;
    assert!(!ok && text.contains("dev-b may not"), "{text}");
    let (ok, text) =
        call(&lead, "task", serde_json::json!({"action": "note", "task": task, "note": "scope moved"})).await;
    assert!(ok, "{text}");
    let (ok, text) = call(&lead, "milestone", remove(&digest)).await;
    assert!(!ok && text.contains("preview it again") && text.contains("removal_preview_invalidated"), "{text}");
    assert!(text.contains("call milestone(action: \"removal_preview\")"), "{text}");
    let fresh = answered(&lead, preview).await;
    let fresh = fresh["preview_digest"].as_str().unwrap();
    assert_ne!(fresh, digest);
    let removed = answered(&lead, remove(fresh)).await;
    assert_eq!(removed["outcome"], "milestone_applied", "{removed}");
    let shown = answered(&lead, serde_json::json!({"action": "show", "milestone": m, "all": true})).await;
    assert!(shown.to_string().contains("removed"), "{shown}");

    let (ok, text) =
        call(&lead, "task", serde_json::json!({"action": "create", "board": "sq", "title": "Again"})).await;
    assert!(ok, "{text}");
    let again: TaskId = text.split_whitespace().nth(2).unwrap().trim_end_matches(',').parse().unwrap();
    let close = serde_json::json!({"action": "close", "task": again, "duplicate_of": task, "reason": "the same work"});
    let (ok, text) = call(&lead, "task", close).await;
    assert!(ok && text.contains(&format!("closed as a duplicate of {task}")), "{text}");
    assert!(stores.last(&again).await.unwrap().unwrap().state.is_closed());
}

#[tokio::test]
async fn an_untrusted_thread_reads_the_milestones_and_changes_none() {
    let Some(server) = NatsServer::start() else { return };
    let (mcp, _asker, _stores) = serving(&home("milestones-untrusted"), "dev-a", &server).await;
    let hooked = Envelope::new(user("github"), user("dev-a"), "go").from_webhook();
    let _turn = mcp.begin(&hooked);
    let (url, token) = http_server(&mcp, &hooked.thread_id);
    let client = http_client(&url, &token).await;
    let listed = answered(&client, serde_json::json!({"action": "list"})).await;
    assert_eq!(listed["outcome"], "milestones", "{listed}");
    let create = serde_json::json!({"action": "create", "name": "Injected", "board": "sq"});
    let (ok, text) = call(&client, "milestone", create).await;
    assert!(!ok && text.starts_with("this thread is untrusted"), "{text}");
    let args = serde_json::json!({"action": "create", "board": "sq", "title": "Injected", "milestone": "ms-abc"});
    let (ok, text) = call(&client, "task", args).await;
    assert!(!ok && text.contains("leave out `assignee`, `parent` and `milestone`"), "{text}");
}
