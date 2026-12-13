//! Sessions of a task attempt that needs a trail before development: the harness variant each protocol runs them on,
//! and an ACP harness's permission requests answered through the attempt's gate until it has its trail.

use std::path::Path;

use ants_proto::{Envelope, Requester, TaskChange, TaskOp, TaskOutcome, TaskRequest, UserId, Verdict};

use super::*;
use crate::tasks::attempts::tests::Fixture;
use crate::tasks::gate::AttemptGate;

#[test]
fn copilot_sdk_claude_and_antigravity_gate_themselves_and_acp_runs_its_gate_variant() {
    let mode = |harness: &Harness| harness.gating().map(|h| (h.args.clone(), h.mode.clone(), h.bypasses_permissions()));
    assert_eq!(mode(&builtin("claude")), Some((Vec::new(), Some("default".to_owned()), false)));
    for name in ["copilot", "codex", "antigravity"] {
        assert_eq!(mode(&builtin(name)), None, "{name}");
        assert!(!builtin(name).enforces_trail_gate(), "{name}");
    }
    let asking = builtin("claude").with_tools(Some(Tools::Ask)).unwrap();
    assert_eq!(mode(&asking), Some((Vec::new(), Some("default".to_owned()), false)), "whatever the ant's tools");

    let native = |protocol: &str| custom(&format!("command = \"x\"\nprotocol = \"{protocol}\""));
    for protocol in ["copilot-sdk", "claude"] {
        let harness = native(protocol);
        assert_eq!(harness.gating().as_ref(), Some(&*harness), "{protocol} checks each call itself");
    }
    let agy = native("antigravity");
    assert_eq!(agy.gating().as_ref(), cfg!(unix).then_some(&*agy), "its pre-tool hook checks each call");
    assert_eq!(native("codex").gating().is_some(), cfg!(unix));
    for protocol in ["codex", "antigravity"] {
        let fix = "use a harness of protocol copilot-sdk, claude, codex or antigravity (on Unix)";
        assert!(native(protocol).gate_fix().starts_with(fix));
    }
    let acp = custom("command = \"x\"\nargs = [\"--yolo\"]\nbypass_permissions = true\ngate = { args = [\"--ask\"] }");
    assert_eq!(mode(&acp), Some((vec!["--ask".to_owned()], None, false)));
    assert!(builtin("copilot").gate_fix().starts_with("set gate in [harnesses.copilot]"));

    let define = |text: &str| parse_definitions(text).and_then(|defs| Harnesses::builtin().define(defs));
    let err = |text: &str| format!("{:#}", define(text).unwrap_err());
    assert!(err("[harnesses.custom]\ncommand = \"x\"\ngate = {}").contains("gate must set args or mode"));
    let native = err("[harnesses.custom]\ncommand = \"x\"\nprotocol = \"claude\"\ngate = { mode = \"default\" }");
    assert!(native.contains("gate applies only to protocol acp; protocol claude checks each tool call"), "{native}");
    let blank = err("[harnesses.custom]\ncommand = \"x\"\ngate = { mode = \" \" }");
    assert!(blank.contains("harness custom: gate: harness custom: mode must not be blank"), "{blank}");
}

/// A tool call of `kind` titled `title`.
fn call(kind: ToolKind, title: &str) -> ToolCallUpdateFields {
    ToolCallUpdateFields::new().kind(kind).title(title.to_owned())
}

#[tokio::test]
async fn an_acp_session_of_a_required_attempt_asks_and_the_gate_refuses_development_until_its_trail() {
    let Some(fixture) = Fixture::start().await else { return };
    let (task, fence, thread) = fixture.started("Read the fixture", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&fixture.stores), &ant, &envelope).await.unwrap().unwrap();
    let launch = |harness: Arc<Harness>, allow: &[&str]| {
        let policy = PermissionPolicy::new(Allowlist::parse(allow).unwrap(), None);
        Launch::new(harness, PathBuf::from("/w"), Vec::new(), policy, ModelSettings::default())
    };

    let gated = launch(builtin("claude"), &[]).with_trail_gate(Some(gate.clone()));
    assert_eq!((gated.harness.mode.as_deref(), gated.bypasses_permissions()), (Some("default"), false));
    let asking = builtin("claude").with_tools(Some(Tools::Ask)).unwrap();
    let asking = launch(Arc::new(asking), &["execute:cargo *"]).with_trail_gate(Some(gate.clone()));
    let calls = [
        (call(ToolKind::Read, "Read README.md"), true),
        (call(ToolKind::Search, "grep fn"), true),
        (call(ToolKind::Other, "mcp__ants__run_trail"), true),
        (call(ToolKind::Edit, "Write x.txt"), false),
        (call(ToolKind::Execute, "cargo test"), false),
        (call(ToolKind::Other, "mcp__elsewhere__task"), false),
    ];
    let decide = async |launch: &Launch, fields: &ToolCallUpdateFields| {
        launch.policy.decide(fields, &thread, Path::new("/w")).await
    };
    for (fields, before) in &calls {
        let expected = if *before { Verdict::AllowOnce } else { Verdict::Reject };
        assert_eq!(decide(&gated, fields).await, expected, "{:?}", fields.title);
    }

    let op = TaskOp::Change { task, change: TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() } };
    let mut link = TaskRequest::new(&Requester::Ant(ant), op);
    link.thread_id = Some(thread.clone());
    link.fence = Some(fence);
    assert!(matches!(fixture.keeping.ask(&link).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    for (fields, _) in &calls {
        assert_eq!(
            decide(&gated, fields).await,
            Verdict::AllowOnce,
            "unasked, as the harness runs: {:?}",
            fields.title
        );
    }
    let cargo = call(ToolKind::Execute, "cargo test").raw_input(json!({ "command": "cargo test" }));
    assert_eq!(decide(&asking, &cargo).await, Verdict::AllowOnce, "the ant's allow rules");
    let rm = call(ToolKind::Execute, "rm -rf x").raw_input(json!({ "command": "rm -rf x" }));
    assert_eq!(decide(&asking, &rm).await, Verdict::Reject, "nobody approves it");

    let reviewed =
        custom("command = \"x\"\nbypass_permissions = true\nreview = { mode = \"plan\" }\ngate = { mode = \"ask\" }");
    let review = launch(reviewed, &[]).for_review().unwrap().with_trail_gate(Some(gate));
    assert_eq!(review.harness.mode.as_deref(), Some("plan"), "a review keeps its read-only variant");
}
