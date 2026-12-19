//! What the view draws of the shared milestone the milestone e2e (`crates/ants/tests/e2e/milestones.rs`) read with
//! `ants milestone show --all --json` before the signer and the workers' daemon restarted, after, and with the lead's
//! `milestone` tool after: captured with `ANTS_E2E_MILESTONE_EVIDENCE` into `restart/`. Every pane draws the same
//! rows of all three but the time read, and shows each board's owner, focus, readiness and progress, the blockers,
//! their shared prerequisite (drawn under each, counted in no board's scope) and the pending reviews as the CLI and
//! the tool print them, board by board.

use std::collections::BTreeMap;

use super::*;

const BEFORE: &str = include_str!("restart/cli-before.json");
const AFTER: &str = include_str!("restart/cli-after.json");
const TOOL_AFTER: &str = include_str!("restart/tool-after.json");

/// The milestone `answer` holds, handed to the view as the keeper answers its ShowMilestone.
fn shown(answer: &str) -> (MilestoneId, Milestones) {
    let outcome: TaskReadOutcome = parse(answer);
    let TaskReadOutcome::Milestone(detail) = &outcome else { panic!("not a milestone: {answer}") };
    let ms = detail.milestone.summary.id.clone();
    let mut m = Milestones::default();
    m.take(&show_op(ms.as_str()), outcome);
    (ms, m)
}

/// Every pane the milestone's rows open, the milestone first, and the text of each but its `as of` line.
fn drawn(answer: &str) -> Vec<(Pane, String)> {
    let (ms, milestones) = shown(answer);
    let mut panes = vec![Pane::Milestone(ms)];
    let mut at = 0;
    while let Some(pane) = panes.get(at).cloned() {
        for to in rows(&milestones, &pane).into_iter().filter_map(|row| row.to) {
            if !panes.contains(&to) {
                panes.push(to);
            }
        }
        at += 1;
    }
    panes
        .into_iter()
        .map(|pane| {
            let text = text(&milestones, &pane);
            let kept: Vec<&str> = text.lines().filter(|l| !l.trim_start().starts_with("as of ")).collect();
            (pane, kept.join("\n"))
        })
        .collect()
}

#[test]
fn the_view_draws_the_milestone_alike_before_and_after_the_restart_and_as_the_tool_reads_it() {
    let before = drawn(BEFORE);
    assert_eq!(before.len(), 8, "the milestone, its 3 boards and their 4 tasks: {before:?}");
    assert_eq!(drawn(AFTER), before, "after the restart");
    assert_eq!(drawn(TOOL_AFTER), before, "by the tool");
}

#[test]
fn the_view_shows_owner_scope_holds_reviews_progress_blockers_and_readiness_of_the_restart() {
    let drawn: BTreeMap<String, String> =
        drawn(AFTER).into_iter().map(|(pane, text)| (format!("{pane:?}"), text)).collect();
    let all = drawn.values().cloned().collect::<Vec<_>>().join("\n");
    for line in [
        "[active] Shared",
        "  overall: not ready (boards ants, hub, web); 2 of 5 done, 2 open",
        "  scope: 5 committed at activation, 0 added after; 2 done (2 of the original), 0 failed, 2 open",
        "  left the scope: 0 removed and 1 carried over of the original, 0 removed and 0 carried over of those added",
        "  blockers: 2 of 2 done, 0 failed, 0 waiting on reviews or a result not landed; 0 review(s) pending",
        "  owner: l-ants",
        "  owner: l-hub",
        "  owner: l-web",
        "  focus: focused, spillover on, backlog off",
        "  focus: focused, spillover off, backlog on",
        "  readiness: not ready: no candidate recorded",
        "  review: none pending",
    ] {
        assert!(all.contains(line), "no {line:?} in:\n{all}");
    }
    // The shared prerequisite on `hub` is drawn under both blockers it holds, and counted in no board's scope.
    let board = |b: &str| &drawn[&format!("{:?}", Pane::Board(id("ms-tx9"), b.parse().unwrap()))];
    for b in ["ants", "web"] {
        assert!(board(b).contains("blocked by hub-q42 [done]"), "{}", board(b));
    }
    assert!(board("hub").contains("  scope: 0 committed at activation, 0 added after"), "{}", board("hub"));
    // Each board's own focus, progress and readiness, on its pane and its row of the milestone's.
    let milestone = &drawn[&format!("{:?}", Pane::Milestone(id("ms-tx9")))];
    for (b, focus, scope, row) in [
        (
            "ants",
            "focused, spillover on, backlog off",
            "4 committed at activation, 0 added after; 1 done (1 of the original), 0 failed, 2 open",
            "ants: accepted, owner l-ants, release 0.9.0-e2e, focused; 1 of 4 done, 2 open",
        ),
        (
            "hub",
            "focused, spillover off, backlog on",
            "0 committed at activation, 0 added after; 0 done (0 of the original), 0 failed, 0 open",
            "hub: accepted, owner l-hub, release 1.4.0-e2e, focused; 0 of 0 done, 0 open",
        ),
        (
            "web",
            "focused, spillover off, backlog off",
            "1 committed at activation, 0 added after; 1 done (1 of the original), 0 failed, 0 open",
            "web: accepted, owner l-web, release 0.6.0-e2e, focused; 1 of 1 done, 0 open",
        ),
    ] {
        for line in [
            format!("  focus: {focus}"),
            format!("  scope: {scope}"),
            "  readiness: not ready: no candidate recorded".to_owned(),
        ] {
            assert!(board(b).lines().any(|l| l == line), "no {line:?} on {b}:\n{}", board(b));
        }
        let row = format!("  {row}; not ready: no candidate recorded");
        assert!(milestone.lines().any(|l| l == row), "no {row:?} in:\n{milestone}");
    }
}
