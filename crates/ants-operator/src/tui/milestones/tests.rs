//! Tests of the milestones' view in `ants chat`, over the ants-proto milestone fixtures of ants-nu3.4: what each pane
//! draws ([`render`]), focused, unfocused, restricted and missing data ([`states`]), strings made terminal-safe
//! ([`sanitize`]), the keys moving between and scrolling the panes ([`navigation`]) and the reads following the keeper
//! through the shared client, across a lost connection ([`live`]), and the milestone e2e's answers across a restart
//! ([`restart`]). This module holds the fixtures and helpers they
//! share. Every read-view fixture of ants-nu3.4 is handed in ([`handed`]) but
//! 2b-removal-preview-invalidated and 2c-removal-exposure: they are removal previews, which the view drops, as it does
//! 2-removal-preview. events.json, focus-events.json and requests.json hold events and requests, no read view.

use std::collections::BTreeSet;
use std::sync::LazyLock;

use ants_proto::{
    MilestoneId, ShowMilestoneQuery, TaskId, TaskReadOp, TaskReadOutcome, TaskReadReply, TaskReadRequest,
};
use serde::de::DeserializeOwned;

use super::*;
use crate::test_support::live::at;
use crate::test_support::render::rendered;
use crate::tui::model::{Focus, Model, Page as View};
use crate::tui::nav;
use crate::tui::test_support::model;

mod live;
mod navigation;
mod render;
mod restart;
mod sanitize;
mod states;

const FIXTURES: &str = "../../../../ants-proto/tests/fixtures/milestones";
fn fixture(name: &str) -> String {
    std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../ants-proto/tests/fixtures/milestones").join(name),
    )
    .unwrap()
}
pub(crate) static SNAPSHOT: LazyLock<String> = LazyLock::new(|| fixture("1-milestone-snapshot.json"));
pub(crate) static PREVIEW: LazyLock<String> = LazyLock::new(|| fixture("2-removal-preview.json"));
pub(crate) static WHY: LazyLock<String> = LazyLock::new(|| fixture("3-task-why.json"));
pub(crate) static LIST: LazyLock<String> = LazyLock::new(|| fixture("5-milestone-list.json"));
pub(crate) static ENVELOPE: LazyLock<String> = LazyLock::new(|| fixture("6-read-envelope.json"));
pub(crate) static HISTORY: LazyLock<String> = LazyLock::new(|| fixture("7-milestone-history.json"));

fn parse<T: DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).unwrap_or_else(|e| panic!("a fixture of {FIXTURES}: {e}"))
}

fn id(text: &str) -> MilestoneId {
    text.parse().unwrap()
}

fn task(text: &str) -> TaskId {
    text.parse().unwrap()
}

fn list_op() -> TaskReadOp {
    TaskReadOp::ListMilestones(ants_proto::ListMilestonesQuery::default())
}

fn show_op(milestone: &str) -> TaskReadOp {
    TaskReadOp::ShowMilestone(ShowMilestoneQuery {
        milestone: id(milestone),
        board: None,
        task_scope: MilestoneTaskScope::Open,
        cursor: None,
        limit: None,
    })
}

fn why_op(id: &str) -> TaskReadOp {
    TaskReadOp::TaskWhy { task: task(id) }
}

fn list() -> MilestoneListSnapshot {
    parse(&LIST)
}

fn snapshot() -> MilestoneSnapshot {
    parse(&SNAPSHOT)
}

/// Every fixture's answer as the keeper hands it over: the list, milestones ms-k4p (the snapshot) and ms-r7q (its
/// history), why web-w4 waits, why hub-42 denied (the read envelope), and a removal preview, which the view drops.
pub(crate) fn handed() -> Milestones {
    let mut m = Milestones::default();
    m.take(&list_op(), TaskReadOutcome::Milestones(Box::new(list())));
    m.take(&show_op("ms-k4p"), TaskReadOutcome::Milestone(Box::new(snapshot())));
    m.take(&show_op("ms-r7q"), TaskReadOutcome::Milestone(Box::new(parse(&HISTORY))));
    m.take(&why_op("web-w4"), TaskReadOutcome::TaskWhy(Box::new(parse(&WHY))));
    let envelope: serde_json::Value = parse(&ENVELOPE);
    let request: TaskReadRequest = serde_json::from_value(envelope["request"].clone()).unwrap();
    let reply: TaskReadReply = serde_json::from_value(envelope["reply"].clone()).unwrap();
    m.take(&request.op, reply.outcome);
    let removal =
        TaskReadOp::RemovalPreview { milestone: id("ms-k4p"), tasks: vec![task("web-w2")], request_exclusion: false };
    m.take(&removal, TaskReadOutcome::RemovalPreview(Box::new(parse(&PREVIEW))));
    m
}

/// The lead's decision on a late merge, as the keeper's ShowMilestone carries it once ResolveLateMerge is made: no
/// fixture holds one.
pub(crate) fn decided() -> ants_proto::LateMergeResolution {
    ants_proto::LateMergeResolution {
        by: "quang".parse().unwrap(),
        at: at(3_600),
        action: ants_proto::LateMergeAction::ScopeOnlyAck,
        reason: "landed after the release\u{1b}[2J, harmless".to_owned(),
        created_tasks: Vec::new(),
    }
}

/// Milestone ms-r7q's history with its first late merge decided ([`decided`]).
fn resolved_history() -> MilestoneSnapshot {
    let mut history: MilestoneSnapshot = parse(&HISTORY);
    history.post_completion_warnings[0].resolution = Some(decided());
    history
}

/// Every pane the rows of `milestones` open, from the list down, then the task of the denied why (hub-42) and a
/// milestone not read (ms-zzz).
fn panes(milestones: &Milestones) -> Vec<Pane> {
    let mut panes = vec![Pane::List];
    let mut at = 0;
    while let Some(pane) = panes.get(at).cloned() {
        for to in rows(milestones, &pane).into_iter().filter_map(|row| row.to) {
            if !panes.contains(&to) {
                panes.push(to);
            }
        }
        at += 1;
    }
    panes.push(Pane::Task(id("ms-k4p"), "hub".parse().unwrap(), task("hub-42")));
    panes.push(Pane::Milestone(id("ms-zzz")));
    panes
}

/// The fields the view shows of every fixture, on every pane.
pub(crate) fn every_field_shown() -> BTreeSet<&'static str> {
    let handed = handed();
    let mut shown: BTreeSet<&'static str> =
        panes(&handed).iter().flat_map(|pane| rows(&handed, pane)).filter_map(|row| row.field).collect();
    let mut resolved = handed;
    resolved.take(&show_op("ms-r7q"), TaskReadOutcome::Milestone(Box::new(resolved_history())));
    shown.extend(rows(&resolved, &Pane::Milestone(id("ms-r7q"))).into_iter().filter_map(|row| row.field));
    shown
}

/// The text of `pane`'s rows, a line each.
fn text(milestones: &Milestones, pane: &Pane) -> String {
    let rows = rows(milestones, pane);
    rows.iter()
        .map(|r| r.line.spans.iter().map(|s| s.content.as_ref()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Alice's model with `milestones` handed to the view, showing it, focused.
fn showing(milestones: Milestones) -> Model {
    let mut m = model();
    m.data.milestones = Some(milestones);
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    m
}

fn page(m: &Model) -> &Page {
    let View::Milestones(page) = m.page() else { panic!("not the milestones: {}", m.page().name()) };
    page
}

/// A page opened on `pane`.
fn opened(pane: Pane) -> Page {
    let mut page = Page::default();
    if pane != Pane::List {
        page.panes.push(PaneState::new(pane));
    }
    page
}

/// The view on a `width` by `height` screen.
fn screen(m: &Model, width: u16, height: u16) -> String {
    rendered(width, height, |f| page(m).draw(f, f.area(), m, true))
}

#[test]
fn the_view_reads_nothing_and_drops_a_removal_preview() {
    let mut m = handed();
    let before = (m.list.clone(), m.details.len(), m.why.len());
    let removal =
        TaskReadOp::RemovalPreview { milestone: id("ms-k4p"), tasks: vec![task("web-w2")], request_exclusion: false };
    m.take(&removal, TaskReadOutcome::RemovalPreview(Box::new(parse(&PREVIEW))));
    assert_eq!((m.list.clone(), m.details.len(), m.why.len()), before);
    assert_eq!(m.details.len(), 2, "ms-k4p and ms-r7q");
    assert_eq!(m.why.len(), 2, "web-w4, and hub-42 denied");
}
