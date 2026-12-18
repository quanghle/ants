//! The `milestone` tool's actions turned into keeper requests: each asks what ants-proto's canonical fixture asks for
//! the same change, reads stay reads, and malformed actions are refused before the keeper is asked.

use super::*;

const REQUESTS: &str = include_str!("../../../../../ants-proto/tests/fixtures/milestones/requests.json");

/// The op of the fixture's request `n` (1-based) and its requester and time.
fn fixture(n: usize) -> (TaskOp, UserId, DateTime<Utc>) {
    let requests: Vec<serde_json::Value> = serde_json::from_str(REQUESTS).unwrap();
    let request = &requests[n - 1];
    let op = serde_json::from_value(request["op"].clone()).unwrap();
    let by = request["by"].as_str().unwrap().parse().unwrap();
    let at = request["requested_at"].as_str().unwrap().parse().unwrap();
    (op, by, at)
}

/// The tool's arguments `json` turned into a request by `by` at `at`.
fn ask(json: serde_json::Value, by: &UserId, at: DateTime<Utc>) -> Result<Ask, String> {
    serde_json::from_value::<MilestoneArgs>(json).unwrap().into_ask(by, at)
}

#[test]
fn changes_ask_what_the_shared_fixture_asks() {
    use serde_json::json;
    let cases = [
        (1, json!({"action": "create", "name": "Sign-up on the host", "board": "ants", "release_version": "0.9.0"})),
        (2, json!({"action": "invite", "milestone": "ms-k4p", "board": "hub"})),
        (
            4,
            json!({"action": "accept", "milestone": "ms-k4p", "board": "hub", "release_version": "1.4.0", "owner": "daruk"}),
        ),
        (
            6,
            json!({"action": "set_target", "milestone": "ms-k4p", "board": "ants",
                   "repo": "https://anthub.quangle.net/quang/ants", "branch": "main"}),
        ),
        (
            8,
            json!({"action": "set_target", "milestone": "ms-k4p", "board": "web",
                   "repo": "https://anthub.quangle.net/quang/ants-web", "branch": "main",
                   "tip": "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab", "tip_as_of": "2026-12-14T09:21:30Z"}),
        ),
        (9, json!({"action": "scope_add", "milestone": "ms-k4p", "tasks": ["ants-a1", "ants-a3"], "blocker": true})),
        (11, json!({"action": "activate", "milestone": "ms-k4p"})),
        (12, json!({"action": "focus", "board": "web", "milestone": "ms-k4p", "reason": "messages first shipped"})),
        (13, json!({"action": "policy", "board": "web", "spillover": true, "backlog": false})),
        (14, json!({"action": "freeze", "milestone": "ms-k4p", "reason": "sign-up scope settled"})),
        (
            15,
            json!({"action": "candidate_record", "milestone": "ms-k4p", "board": "ants", "version": "0.9.0-rc.1",
                   "commit": "8318695e49b19c6230e6db515f89415061cab135"}),
        ),
        (
            17,
            json!({"action": "resolve_disarm", "milestone": "ms-k4p", "task": "ants-a4",
                   "pr": "https://anthub.quangle.net/quang/ants#204", "kind": "observed_disarmed",
                   "observed_head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
                   "observed_at": "2026-12-15T18:10:00Z", "reason": "verified merge queue cancelled"}),
        ),
        (
            18,
            json!({"action": "carry_over", "milestone": "ms-k4p", "tasks": ["web-w5"], "to": "ms-k4q",
                   "reason": "sign-up, part two"}),
        ),
        (19, json!({"action": "complete", "milestone": "ms-k4p"})),
    ];
    for (n, args) in cases {
        let (op, by, at) = fixture(n);
        assert_eq!(ask(args, &by, at), Ok(Ask::Change(op)), "fixture request {n}");
    }
}

#[test]
fn a_removal_asks_under_its_approved_digest_as_the_fixture_does() {
    let (op, _, _) = fixture(16);
    let quang: UserId = "quang".parse().unwrap();
    let at = "2026-12-15T17:58:00Z".parse().unwrap();
    let args = serde_json::json!({
        "action": "remove", "milestone": "ms-k4p", "tasks": ["ants-a4"],
        "reason": "deferred to 0.10: sign-up throttling not ready",
        "preview_digest": "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a",
        "request_exclusion": true, "approve": ["ants"],
        "void_candidates": ["ants=0.9.0-rc.1@8318695e49b19c6230e6db515f89415061cab135"],
        "void_reason": "void rc.1; rebuild without throttling",
    });
    assert_eq!(ask(args, &quang, at), Ok(Ask::Change(op)));
    let undigested =
        serde_json::json!({"action": "remove", "milestone": "ms-k4p", "tasks": ["ants-a4"], "reason": "r"});
    assert!(ask(undigested, &quang, at).unwrap_err().contains("removal_preview returns it"));
}

#[test]
fn reads_stay_reads_and_every_action_is_known() {
    let me: UserId = "dev-a".parse().unwrap();
    let now = Utc::now();
    let preview = serde_json::json!({"action": "removal_preview", "milestone": "ms-k4p", "tasks": ["sq-1"]});
    assert!(matches!(ask(preview, &me, now), Ok(Ask::Read(TaskReadOp::RemovalPreview { .. }))));
    for action in READS {
        assert!(ACTIONS.contains(action));
    }
    let err = ask(serde_json::json!({"action": "publish", "milestone": "ms-k4p"}), &me, now).unwrap_err();
    assert!(err.contains("the action is one of"), "{err}");
    let no_kind = serde_json::json!({"action": "resolve_disarm", "milestone": "ms-k4p", "task": "sq-1",
                                     "pr": "https://h/a/r#1", "reason": "r"});
    assert!(ask(no_kind, &me, now).unwrap_err().contains("observed_disarmed or accepted_risk"));
}

#[test]
fn a_removal_refusal_names_the_digest_argument_of_both_tools() {
    let text = refused(&TaskRefusal::RemovalPreviewRequired { milestone: "ms-k4p".parse().unwrap() }, false);
    assert!(text.contains("milestone(action: \"removal_preview\", milestone: \"ms-k4p\""), "{text}");
    assert!(text.contains("`preview_digest` on milestone's `remove`"), "{text}");
    assert!(text.contains("`removal_preview_digest` on task's `close`"), "{text}");
}

/// The backticked words of `text` between `from` and the next `)` or `;`.
fn listed<'a>(text: &'a str, from: &str) -> Vec<&'a str> {
    let at = text.find(from).unwrap_or_else(|| panic!("no {from:?}")) + from.len();
    text[at..][..text[at..].find([')', ';']).unwrap()].split(", ").map(|w| w.trim_matches('`')).collect()
}

#[test]
fn the_docs_name_the_tool_s_actions_and_arguments() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let tools = std::fs::read_to_string(root.join("docs/architecture/mcp-tools.md")).unwrap();
    let row = tools.lines().find(|l| l.starts_with("| `milestone(action")).expect("the milestone row");
    let changes: Vec<_> = ACTIONS.iter().copied().filter(|a| !READS.contains(a)).collect();
    assert_eq!(listed(row, "The changes ("), changes);
    let schema = serde_json::to_value(schemars::schema_for!(MilestoneArgs)).unwrap();
    let properties = schema["properties"].as_object().unwrap();
    for argument in listed(row, "one argument per flag (") {
        assert!(properties.contains_key(argument), "the row names no argument {argument}");
    }
    let skill = std::fs::read_to_string(root.join("contrib/skills/ants-tasks/SKILL.md")).unwrap();
    let line = skill.lines().position(|l| l.starts_with("- **Milestones:**")).unwrap();
    let section = skill.lines().skip(line).take_while(|l| !l.starts_with("- **Unrouted")).collect::<String>();
    for word in section.split('`').skip(1).step_by(2) {
        let word = word.trim_start_matches('{').split('"').nth(3).unwrap_or(word);
        // The section's other words: the tools, the `task` tool's actions and the arguments it names.
        let others = ["milestone", "task", "why", "tasks", "preview_digest"];
        if word.chars().all(|c| c.is_ascii_lowercase() || c == '_') && !others.contains(&word) {
            assert!(ACTIONS.contains(&word), "the skill names no action {word}");
        }
    }
}

#[test]
fn a_leave_without_a_preview_digest_takes_no_term_of_a_removal() {
    let me: UserId = "dev-a".parse().unwrap();
    let now = Utc::now();
    let leave = serde_json::json!({"action": "leave", "milestone": "ms-k4p", "board": "sq", "reason": "r"});
    assert!(matches!(ask(leave.clone(), &me, now), Ok(Ask::Change(_))));
    let terms = [
        ("request_exclusion", serde_json::json!(true)),
        ("approve", serde_json::json!(["sq"])),
        ("void_candidates", serde_json::json!(["sq=1.0.0@abc"])),
        ("void_reason", serde_json::json!("why")),
        ("then", serde_json::json!("revert")),
        ("follow_ups", serde_json::json!(["sq=Revert it"])),
    ];
    for (field, value) in terms {
        let mut args = leave.clone();
        args[field] = value;
        let err = ask(args, &me, now).unwrap_err();
        assert!(err.starts_with("the terms of a removal go with `preview_digest`"), "{field}: {err}");
    }
}
