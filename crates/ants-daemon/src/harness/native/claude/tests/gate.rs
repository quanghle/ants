//! A session of a task attempt that needs a trail registers a `PreToolUse` hook as it initializes, and the hook's
//! callbacks deny every tool call but those reading, searching or calling ants' own tools until the attempt has its
//! trail, under any permission mode.

use ants_proto::{Envelope, Requester, TaskChange, TaskOp, TaskOutcome, TaskRequest, UserId};

use super::*;
use crate::tasks::attempts::tests::Fixture as Tasks;
use crate::tasks::gate::AttemptGate;

/// The tools Claude Code asks the hook about in each turn, and whether each runs before the attempt's trail.
const TOOLS: [(&str, bool); 7] = [
    ("Read", true),
    ("Grep", true),
    ("ToolSearch", true),
    ("mcp__ants__run_trail", true),
    ("Bash", false),
    ("Write", false),
    ("mcp__elsewhere__task", false),
];

/// Claude Code calling the trail gate's hook back, as its control request `h<n>`, before running `tool`.
fn hook(n: usize, tool: &str) -> String {
    let input = json!({ "hook_event_name": "PreToolUse", "tool_name": tool, "tool_input": {} });
    let request = json!({ "subtype": "hook_callback", "callback_id": "ants_trail_gate", "input": input,
        "tool_use_id": format!("toolu_{n}") });
    json!({ "type": "control_request", "request_id": format!("h{n}"), "request": request }).to_string()
}

/// A turn asking the hook about each of [`TOOLS`], one callback after the answer to the one before, numbered from
/// `first`.
fn turn(first: usize) -> Vec<Vec<String>> {
    let mut blocks: Vec<Vec<String>> =
        TOOLS.iter().enumerate().map(|(i, (tool, _))| vec![hook(first + i, tool)]).collect();
    blocks[0].insert(0, init());
    blocks.push(vec![text("Done"), result(0.1, json!({}))]);
    blocks
}

#[tokio::test]
async fn pre_tool_use_callbacks_hold_tools_under_bypass_permissions_until_the_attempt_has_its_trail() {
    let Some(tasks) = Tasks::start().await else { return };
    let (task, fence, thread) = tasks.started("Read the fixture", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&tasks.stores), &ant, &envelope).await.unwrap().unwrap();

    let native = Fixture::new("claude-trail-gate", "mode = \"bypassPermissions\"");
    let mut blocks = vec![vec![signed_in()]];
    blocks.extend(turn(0));
    blocks.extend(turn(TOOLS.len()));
    native.script(None, &blocks);
    let launch = native.launch(ModelSettings::default()).for_thread(&thread).with_trail_gate(Some(gate));
    let session = Session::start(&launch, None).await.unwrap();
    assert_eq!(session.prompt("inspect the fixture").await.unwrap(), "Done");

    let op = TaskOp::Change { task, change: TaskChange::AttemptNoTrail { reason: "a one-line fixture".to_owned() } };
    let mut skip = TaskRequest::new(&Requester::Ant(ant), op);
    skip.thread_id = Some(thread);
    skip.fence = Some(fence);
    assert!(matches!(tasks.keeping.ask(&skip).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    assert_eq!(session.prompt("after recording a skip").await.unwrap(), "Done");
    session.close().await;

    let received = native.received(2);
    assert_eq!(received[0]["request"]["hooks"], control::trail_gate_hooks(), "registered as it initializes");
    let answers: Vec<&Value> = received
        .iter()
        .filter(|line| line["response"]["request_id"].as_str().is_some_and(|id| id.starts_with('h')))
        .map(|line| &line["response"])
        .collect();
    assert_eq!(answers.len(), 2 * TOOLS.len(), "{received:?}");
    for (n, answer) in answers.iter().enumerate() {
        let (tool, before) = TOOLS[n % TOOLS.len()];
        assert_eq!(
            (answer["subtype"].as_str(), answer["request_id"].as_str()),
            (Some("success"), Some(&*format!("h{n}")))
        );
        let output = &answer["response"]["hookSpecificOutput"];
        if before || n >= TOOLS.len() {
            assert_eq!(answer["response"], json!({}), "{tool} goes on, turn {}", n / TOOLS.len());
        } else {
            assert_eq!(
                (output["hookEventName"].as_str(), output["permissionDecision"].as_str()),
                (Some("PreToolUse"), Some("deny")),
                "{tool}"
            );
            let why = output["permissionDecisionReason"].as_str().unwrap();
            assert!(why.contains("requires a trail before development") && why.contains("run_trail"), "{why}");
            assert!(why.contains("mcp__ants__find_trails") && why.contains("mcp__ants__task,"), "{why}");
        }
    }
}

#[tokio::test]
async fn a_session_of_no_gated_attempt_registers_no_hook() {
    let native = Fixture::new("claude-no-trail-gate", "");
    native.script(None, &[vec![signed_in()]]);
    let session = Session::start(&native.launch(ModelSettings::default()), None).await.unwrap();
    session.close().await;
    assert_eq!(native.received(2)[0]["request"], json!({ "subtype": "initialize", "hooks": null }));
}
