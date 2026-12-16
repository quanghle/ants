//! What `ants milestone` prints of each fixture, compared to its snapshot (`tests/snapshots/`), and that it stays
//! safe and whole when the keeper relays hostile text, a board the reader may not read, or data still missing.

use ants_proto::{
    LateMergeWarning, MilestoneListSnapshot, MilestoneSnapshot, RemovalExposure, RemovalPreview, TaskOutcome,
    TaskReadDenial, TaskRefusal, TaskWhySnapshot,
};
use serde_json::{Value, json};

use super::super::render;
use super::{EXPOSURE, HISTORY, INVALIDATED, LIST, PREVIEW, SNAPSHOT, WHY, read, snapshot, terminal_safe};

#[test]
fn a_three_board_milestone_shows_each_boards_target_focus_candidate_and_tasks() {
    snapshot("show", &render::show(&read::<MilestoneSnapshot>(SNAPSHOT)));
}

#[test]
fn a_completed_milestone_shows_its_removals_their_evidence_and_what_they_still_expose() {
    let lines = render::show(&read::<MilestoneSnapshot>(HISTORY));
    assert!(lines.iter().any(|l| l.contains(render::NOT_EXCLUSION)));
    snapshot("history", &lines);
}

#[test]
fn a_list_shows_each_boards_focus_and_part() {
    snapshot("list", &render::list(&read::<MilestoneListSnapshot>(LIST)));
}

#[test]
fn a_removal_preview_shows_the_three_kinds_of_evidence_apart_and_the_digest_to_approve() {
    let preview: RemovalPreview = read(PREVIEW);
    let lines = render::preview(&preview);
    let text = lines.join("\n");
    for kind in ["landed:", "contained (history only):", "verified in candidate:"] {
        assert!(text.contains(kind), "{kind} missing");
    }
    assert!(text.contains(&preview.preview_digest));
    assert!(!text.contains("excluded") && !text.contains("not contained"), "nothing claims work left out");
    snapshot("preview", &lines);
}

#[test]
fn an_invalidated_preview_names_each_change_and_how_to_preview_again() {
    let outcome: TaskOutcome = read(INVALIDATED);
    snapshot("invalidated", &render::outcome(&outcome));
}

#[test]
fn the_removal_watch_tells_observed_disarms_from_accepted_risk_and_late_merges() {
    let fixture: Value = read(EXPOSURE);
    let exposures: Vec<RemovalExposure> = serde_json::from_value(fixture["removal_exposures"].clone()).unwrap();
    let warnings: Vec<LateMergeWarning> = serde_json::from_value(fixture["post_completion_warnings"].clone()).unwrap();
    snapshot("removal-watch", &render::removal_watch(&exposures, &warnings));
}

#[test]
fn why_names_the_hold_beside_what_blocks() {
    snapshot("why", &render::why(&read::<TaskWhySnapshot>(WHY)));
}

#[test]
fn refusals_and_denials_say_what_to_do_next() {
    let refusals: Vec<TaskRefusal> = serde_json::from_value(json!([
        {"refusal": "no_such_milestone", "milestone": "ms-zzz"},
        {"refusal": "board_not_participating", "board": "web", "milestone": "ms-k4p"},
        {"refusal": "milestone_wrong_phase", "milestone": "ms-k4p", "phase": "complete", "why": "it completed\u{1b}[2J"},
        {"refusal": "milestone_held", "task": "web-w4", "board": "web",
         "hold": {"hold": "frozen", "milestone": "ms-k4p", "milestone_name": "Sign-up", "phase": "feature_freeze"}},
        {"refusal": "removal_preview_required", "milestone": "ms-k4p"},
        {"refusal": "disarm_head_mismatch", "expected": "aaaa", "got": "bbbb"},
        {"refusal": "disarm_contradicts_forge", "arm": {"state": "armed"}},
        {"refusal": "pull_already_landed", "pr_url": "https://anthub.quangle.net/quang/ants#204"},
        {"refusal": "approval_required", "board": "ants", "milestone": "ms-k4p"},
        {"refusal": "decision_required", "board": "ants", "milestone": "ms-k4p"},
        {"refusal": "board_not_ready", "board": "ants",
         "reasons": [{"code": "blocker_open", "count": 1}, {"code": "candidate_missing"}]},
        {"refusal": "not_yet_enabled", "what": "milestones"},
        {"refusal": "not_allowed", "by": "mipha", "what": "freeze milestone ms-k4p"},
    ]))
    .unwrap();
    let mut lines: Vec<String> = refusals.iter().flat_map(render::refused).collect();
    lines.push(render::denial(&TaskReadDenial::NotFound { what: "milestone ms-zzz".to_owned() }));
    lines.push(render::denial(&TaskReadDenial::Invalid { why: "a list shows 1-200 milestones".to_owned() }));
    assert!(terminal_safe(&lines.join("\n")));
    snapshot("refusals", &lines);
}

#[test]
fn changes_applied_name_their_record_follow_ups_and_disarms_left() {
    let outcomes: Vec<TaskOutcome> = serde_json::from_value(json!([
        {"outcome": "milestone_applied", "milestone": "ms-k4p", "last": 420, "created_tasks": ["ants-a9"],
         "outstanding_disarms": [{
            "removal_seq": 420, "task": "ants-a4", "board": "ants",
            "pr_url": "https://anthub.quangle.net/quang/ants#204",
            "current_head": "cccc3333cccc3333cccc3333cccc3333cccc3333",
            "observable_arm": {"state": "queued"},
            "status": {"status": "pending", "since": "2026-12-15T18:00:00Z",
                       "trigger": {"kind": "removal_requested_exclusion"}}
         }]},
        {"outcome": "focus_applied", "board": "web", "last": 9},
        {"outcome": "milestone_changed", "milestone": "ms-k4p"},
        {"outcome": "focus_changed", "board": "web"},
    ]))
    .unwrap();
    snapshot("outcomes", &outcomes.iter().flat_map(render::outcome).collect::<Vec<_>>());
}

/// Every string of `value` with control and bidi characters around it.
fn poison(value: &mut Value) {
    match value {
        Value::String(s) => *s = format!("\u{1b}]8;;x\u{7}{s}\u{202e}\r\n\u{1b}[31m"),
        Value::Array(items) => items.iter_mut().for_each(poison),
        Value::Object(fields) => fields.iter_mut().for_each(|(_, v)| poison(v)),
        _ => {}
    }
}

/// The free text fields of the fixtures; a `reason` that is a snake_case code is a tag, not text.
const FREE_TEXT: &[&str] = &["name", "title", "reason", "note", "milestone_name", "focus_name", "active_focus_name"];

fn poison_free_text(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(poison_free_text),
        Value::Object(fields) => {
            for (key, v) in fields.iter_mut() {
                let code = v.as_str().is_some_and(|s| s.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'));
                if FREE_TEXT.contains(&key.as_str()) && !code { poison(v) } else { poison_free_text(v) }
            }
        }
        _ => {}
    }
}

#[test]
fn hostile_text_from_the_keeper_never_reaches_the_terminal() {
    let mut texts = Vec::new();
    for fixture in [SNAPSHOT, HISTORY] {
        let mut value: Value = read(fixture);
        poison_free_text(&mut value);
        texts.push(render::show(&serde_json::from_value(value).unwrap()).join("\n"));
    }
    let mut list: Value = read(LIST);
    poison_free_text(&mut list);
    texts.push(render::list(&serde_json::from_value(list).unwrap()).join("\n"));
    let mut preview: Value = read(PREVIEW);
    poison_free_text(&mut preview);
    texts.push(render::preview(&serde_json::from_value(preview).unwrap()).join("\n"));
    let mut why: Value = read(WHY);
    poison_free_text(&mut why);
    texts.push(render::why(&serde_json::from_value(why).unwrap()).join("\n"));
    for text in &texts {
        assert!(terminal_safe(text), "{text:?}");
    }
    assert!(texts[0].contains("]8;;xSign-up on the host"), "the text stays, its escapes go: {}", texts[0]);
}

#[test]
fn a_board_the_reader_may_not_read_shows_its_part_only() {
    let mut value: Value = read(SNAPSHOT);
    value["boards"][1]["readable"] = json!(false);
    let snapshot: MilestoneSnapshot = serde_json::from_value(value).unwrap();
    let hidden = &snapshot.boards[1].summary.board;
    let lines = render::show(&snapshot);
    let of_board: Vec<&String> = lines.iter().filter(|l| l.contains(&format!("board {hidden}"))).collect();
    assert_eq!(of_board.len(), 1, "{lines:#?}");
    assert!(of_board[0].ends_with("(not readable)"));

    let mut value: Value = read(LIST);
    value["board_focuses"][0]["readable"] = json!(false);
    value["milestones"][0]["boards"][0]["readable"] = json!(false);
    let lines = render::list(&serde_json::from_value(value).unwrap());
    assert_eq!(lines.iter().filter(|l| l.contains("(not readable)")).count(), 2, "{lines:#?}");
}

#[test]
fn missing_data_shows_as_none_unset_or_unknown() {
    let mut value: Value = read(SNAPSHOT);
    let board = &mut value["boards"][0];
    board["local_owner"] = Value::Null;
    board["release_version"] = Value::Null;
    board["candidate"] = Value::Null;
    board["target"] = json!({"kind": "unset"});
    board["not_ready_reasons"] = json!([]);
    board["tasks"] = json!([]);
    value["overall"]["not_ready_boards"] = json!([]);
    let lines = render::show(&serde_json::from_value(value).unwrap());
    for expected in
        ["  owner: none", "  release version: none", "  target: unset", "  candidate: none", "  readiness: not ready"]
    {
        assert!(lines.iter().any(|l| l == expected), "{expected:?} missing: {lines:#?}");
    }
    let empty = MilestoneListSnapshot {
        milestones: Vec::new(),
        board_focuses: Vec::new(),
        total: 0,
        truncated: false,
        next_cursor: None,
        ..read(LIST)
    };
    assert_eq!(render::list(&empty)[0], "no milestone");
}
