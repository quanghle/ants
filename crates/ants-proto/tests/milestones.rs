//! The milestone wire contract against its canonical fixtures (`tests/fixtures/milestones/`, which ants-client,
//! ants-web and the keeper reuse): each reads as its type and writes back exactly as written, a list agrees with the
//! detail it summarizes, one shared milestone keeps its id through three boards' targets, scope changes and a
//! carryover, malformed reads and requests are refused, and what a board with no focus writes is unchanged.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use ants_proto::*;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

const SNAPSHOT: &str = include_str!("fixtures/milestones/1-milestone-snapshot.json");
const PREVIEW: &str = include_str!("fixtures/milestones/2-removal-preview.json");
const INVALIDATED: &str = include_str!("fixtures/milestones/2b-removal-preview-invalidated.json");
const EXPOSURE: &str = include_str!("fixtures/milestones/2c-removal-exposure.json");
const WHY: &str = include_str!("fixtures/milestones/3-task-why.json");
const LIST: &str = include_str!("fixtures/milestones/5-milestone-list.json");
const ENVELOPE: &str = include_str!("fixtures/milestones/6-read-envelope.json");
const HISTORY: &str = include_str!("fixtures/milestones/7-milestone-history.json");
const REQUESTS: &str = include_str!("fixtures/milestones/requests.json");
const EVENTS: &str = include_str!("fixtures/milestones/events.json");
const FOCUS_EVENTS: &str = include_str!("fixtures/milestones/focus-events.json");

/// `fixture` read as a `T`, after checking that `T` writes it back as the same JSON, field for field.
fn exact<T: Serialize + DeserializeOwned>(fixture: &str) -> T {
    let written: Value = serde_json::from_str(fixture).unwrap();
    exact_value(&written)
}

fn exact_value<T: Serialize + DeserializeOwned>(written: &Value) -> T {
    let read: T = serde_json::from_value(written.clone()).unwrap();
    assert_eq!(&serde_json::to_value(&read).unwrap(), written, "{} writes back otherwise", std::any::type_name::<T>());
    read
}

fn id(s: &str) -> MilestoneId {
    s.parse().unwrap()
}

fn board(s: &str) -> BoardPrefix {
    s.parse().unwrap()
}

#[test]
fn every_fixture_reads_as_its_type_and_writes_back_exactly() {
    let snapshot: MilestoneSnapshot = exact(SNAPSHOT);
    assert_eq!(snapshot.boards.len(), 3);
    let preview: RemovalPreview = exact(PREVIEW);
    assert_eq!(preview.items.len(), 5);
    let why: TaskWhySnapshot = exact(WHY);
    assert_eq!(why.dispatch_rank, None);
    let list: MilestoneListSnapshot = exact(LIST);
    assert_eq!(list.total, 2);
    let history: MilestoneSnapshot = exact(HISTORY);
    assert_eq!(history.milestone.summary.phase, MilestonePhase::Complete);

    let TaskOutcome::Refused { refusal: TaskRefusal::RemovalPreviewInvalidated { milestone, reasons } } =
        exact(INVALIDATED)
    else {
        panic!("a refusal of an invalidated preview")
    };
    assert_eq!(milestone, id("ms-k4p"));
    assert!(reasons.contains(&PreviewInvalidationReason::BoardTargetChanged { board: board("web") }));

    let exposure: Value = serde_json::from_str(EXPOSURE).unwrap();
    let exposures: Vec<RemovalExposure> = exact_value(&exposure["removal_exposures"]);
    let warnings: Vec<LateMergeWarning> = exact_value(&exposure["post_completion_warnings"]);
    assert_eq!((exposures[0].watched_prs.len(), warnings.len()), (6, 1));
}

#[test]
fn a_list_entry_equals_the_detail_entry_at_the_same_log_seq() {
    let snapshot: MilestoneSnapshot = exact(SNAPSHOT);
    let list: MilestoneListSnapshot = exact(LIST);
    assert_eq!(snapshot.log_seq, list.log_seq);
    let item = list.milestones.iter().find(|m| m.milestone.id == snapshot.milestone.summary.id).unwrap();
    assert_eq!(item.milestone, snapshot.milestone.summary);
    assert_eq!(item.overall, snapshot.overall);
    let details: Vec<&MilestoneBoardSummary> = snapshot.boards.iter().map(|b| &b.summary).collect();
    assert_eq!(item.boards.iter().collect::<Vec<_>>(), details);
    // The overall counts are the boards' added.
    let added = details.iter().fold(0, |n, b| n + b.counts.original_committed);
    assert_eq!(added, snapshot.overall.counts.original_committed);
    let remaining = details.iter().fold(0, |n, b| n + b.counts.remaining_open);
    assert_eq!(remaining, snapshot.overall.counts.remaining_open);
}

#[test]
fn every_open_row_is_shown_with_its_rank_or_what_holds_it() {
    let snapshot: MilestoneSnapshot = exact(SNAPSHOT);
    for entry in &snapshot.boards {
        assert!(entry.summary.readable, "v1 restricts no board");
        assert_eq!(usize::try_from(entry.tasks_total).unwrap(), entry.tasks.len());
        assert_eq!(entry.tasks.len(), usize::try_from(entry.summary.counts.remaining_open).unwrap());
        for row in &entry.tasks {
            assert!(!row.state.is_closed());
            // A rank only for an open task, ready and not held.
            if row.dispatch_rank.is_some() {
                assert_eq!(row.state, TaskState::Open);
                assert!(row.focus_hold.is_none() && row.waiting_on_prereqs.is_empty());
            }
        }
    }
    let web = &snapshot.boards[2];
    assert_eq!(web.summary.focus.status, FocusStatus::Pending { active_focus: id("ms-msg") });
    let w4 = &web.tasks[0];
    assert!(w4.focus_hold.is_some() && !w4.waiting_on_prereqs.is_empty(), "blocked and held both show");
}

#[test]
fn removal_history_keeps_its_evidence_and_shows_its_exposure_beside_it() {
    let history: MilestoneSnapshot = exact(HISTORY);
    let mut warnings = 0;
    let mut pending = 0;
    for entry in &history.boards {
        let records: BTreeSet<(u64, &TaskId)> =
            entry.removal_records.iter().map(|r| (r.removal_seq, &r.task)).collect();
        let exposed: BTreeSet<(u64, &TaskId)> =
            entry.removal_exposures.iter().map(|e| (e.removal_seq, &e.task)).collect();
        assert_eq!(records, exposed, "each record joins its exposure on board {}", entry.summary.board);
        for record in &entry.removal_records {
            // A removal on a pinned candidate records a decision naming that candidate.
            if let EvidenceTarget::Candidate { version, commit } = &record.evidence_at_apply.board_target {
                let decision = record.candidate_decision.as_ref().expect("a decision on a pinned candidate");
                assert_eq!((&decision.version, &decision.commit), (version, commit));
            }
            assert!(record.approval.is_some(), "removed after the freeze, so approved");
        }
        for exposure in &entry.removal_exposures {
            for watched in exposure.watched_prs.values() {
                let active = watched.watch_state == WatchedPrState::Active;
                if active && matches!(watched.disarm, Some(DisarmStatus::Pending { .. })) {
                    pending += 1;
                }
            }
            warnings += exposure.late_merges.iter().filter(|m| m.post_completion).count();
        }
    }
    assert_eq!(history.overall.pending_disarms, pending);
    assert_eq!(usize::try_from(history.overall.late_merge_warnings).unwrap(), warnings);
    assert_eq!(history.post_completion_warnings.len(), warnings);
    assert!(history.milestone.post_completion_exposure);
}

#[test]
fn a_read_and_its_answer_name_one_route_and_echo_the_request() {
    let envelope: Value = serde_json::from_str(ENVELOPE).unwrap();
    let request: TaskReadRequest = exact_value(&envelope["request"]);
    let reply: TaskReadReply = exact_value(&envelope["reply"]);
    assert_eq!(request.subject(), "ants.taskread.alice.web");
    assert_eq!(request.reply_subject(), "_INBOX.alice.taskread.web");
    request.check_subject("ants.taskread.alice.web").unwrap();
    for forged in ["ants.taskread.alice.person", "ants.taskread.alice", "ants.taskread.bob.web"] {
        assert!(request.check_subject(forged).is_err(), "{forged}");
    }
    assert_eq!(reply.request_id, request.id);
    assert_eq!(reply.subject(), request.reply_subject());
    assert_eq!(reply.outcome, TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "task hub-42".to_owned() }));

    // Each route has its own subjects: a human's CLI replies are never under its web devices' inbox.
    let alice: UserId = "alice".parse().unwrap();
    let routed = |route| TaskReadRequest { by: alice.clone(), route, ..request.clone() };
    let subjects = |route| (routed(route).subject(), routed(route).reply_subject());
    assert_eq!(subjects(TaskReadRoute::Ant), ("ants.taskread.alice".to_owned(), "_INBOX.alice.taskread".to_owned()));
    assert_eq!(
        subjects(TaskReadRoute::Person),
        ("ants.taskread.alice.person".to_owned(), "_PERSON.alice.taskread".to_owned())
    );
}

#[test]
fn snapshots_read_through_the_reply_envelope() {
    let snapshot: MilestoneSnapshot = exact(SNAPSHOT);
    let reply = TaskReadReply {
        request_id: "01a275e1-1111-7000-8000-000000000001".parse().unwrap(),
        by: "alice".parse().unwrap(),
        route: TaskReadRoute::Web,
        outcome: TaskReadOutcome::Milestone(Box::new(snapshot)),
    };
    let written = serde_json::to_value(&reply).unwrap();
    assert_eq!(written["outcome"], "milestone");
    assert_eq!(written["milestone"]["id"], "ms-k4p");
    assert_eq!(serde_json::from_value::<TaskReadReply>(written).unwrap(), reply);
}

#[test]
fn one_shared_milestone_keeps_its_id_through_targets_scope_changes_and_carryover() {
    let requests: Vec<TaskRequest> = exact(REQUESTS);
    let events: Vec<MilestoneEvent> = exact(EVENTS);
    let focus: Vec<FocusEvent> = exact(FOCUS_EVENTS);
    let shared = id("ms-k4p");

    for request in &requests {
        request.check_op().unwrap_or_else(|refusal| panic!("{refusal}: {request:?}"));
        match &request.op {
            TaskOp::Milestone(op) => assert!(op.milestone().is_none_or(|m| *m == shared)),
            TaskOp::BoardFocus(op) => assert_eq!(op.board(), &board("web")),
            op => panic!("not a milestone request: {op:?}"),
        }
    }
    let targets: BTreeMap<BoardPrefix, String> = events
        .iter()
        .filter_map(|e| match &e.change {
            MilestoneChange::BoardTargetSet { board, repo, .. } => Some((board.clone(), repo.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(targets.len(), 3, "three boards, three targets");
    assert_eq!(targets.values().collect::<BTreeSet<_>>().len(), 3, "in three repositories");

    let (ours, carried): (Vec<&MilestoneEvent>, Vec<&MilestoneEvent>) =
        events.iter().partition(|e| e.milestone == shared);
    let kinds: Vec<&str> = ours.iter().map(|e| e.change.as_str()).collect();
    for kind in ["created", "scope_added", "activated", "frozen", "tasks_removed", "carried_over", "completed"] {
        assert!(kinds.contains(&kind), "{kind}");
    }
    let [moved] = carried.as_slice() else { panic!("one carryover in") };
    let MilestoneChange::CarriedOverIn { from, tasks, .. } = &moved.change else { panic!() };
    let MilestoneChange::CarriedOver { to, tasks: out, .. } =
        &ours.iter().find(|e| e.change.as_str() == "carried_over").unwrap().change
    else {
        panic!()
    };
    assert_eq!((from, Some(&moved.milestone), tasks), (&shared, to.as_ref(), out));
    assert!(
        focus.iter().any(|e| matches!(&e.change, FocusChange::AutoFocused { milestone, .. } if *milestone == shared))
    );

    // Every request a lead makes of it round-trips on the request's own subject.
    for request in &requests {
        let back: TaskRequest = serde_json::from_slice(&serde_json::to_vec(request).unwrap()).unwrap();
        assert_eq!(&back, request);
        back.check_subject(&request.subject()).unwrap();
    }
}

#[test]
fn malformed_milestone_requests_and_reads_are_refused() {
    let requests: Vec<TaskRequest> = exact(REQUESTS);
    let invalid = |request: &TaskRequest| matches!(request.check_op(), Err(TaskRefusal::Invalid { .. }));

    let mut fenced = requests[0].clone();
    fenced.fence = Some(7);
    assert!(invalid(&fenced), "a milestone request names no attempt");
    let mut webhook = requests[0].clone();
    webhook.webhook = true;
    assert!(invalid(&webhook), "a webhook acts on no milestone");
    let mut no_digest =
        requests.iter().find(|r| matches!(&r.op, TaskOp::Milestone(MilestoneOp::RemoveTasks { .. }))).unwrap().clone();
    let TaskOp::Milestone(MilestoneOp::RemoveTasks { removal, .. }) = &mut no_digest.op else { unreachable!() };
    removal.preview_digest = "sha256:".to_owned();
    assert!(invalid(&no_digest));
    let replaced =
        TaskChange::DuplicateDepReplaced { from: "ants-a4".parse().unwrap(), to: "ants-a3".parse().unwrap() };
    let forged = TaskRequest::new(
        &Requester::Human("quang".parse().unwrap()),
        TaskOp::Change { task: "ants-a5".parse().unwrap(), change: replaced },
    );
    assert!(invalid(&forged), "only the keeper moves a duplicate's dependents");
    let mut settled = forged;
    settled.op = TaskOp::Change {
        task: "ants-a5".parse().unwrap(),
        change: TaskChange::DuplicateSettled { skipped: Vec::new() },
    };
    assert!(invalid(&settled), "only the keeper settles a duplicate's moves");
    let mut planned = TaskChange::closed(Resolution::Done, "a duplicate", None);
    if let TaskChange::Closed { duplicate, .. } = &mut planned {
        duplicate.duplicate_of = Some("ants-a3".parse().unwrap());
        duplicate.pending = Some(Box::new(PendingDuplicate {
            original: "ants-a3".parse().unwrap(),
            close_seq: 9,
            moves: Vec::new(),
            milestone: None,
        }));
    }
    settled.op = TaskOp::Change { task: "ants-a5".parse().unwrap(), change: planned };
    assert!(invalid(&settled), "only the keeper plans a duplicate's moves");
    assert!(
        !TaskOp::Milestone(MilestoneOp::Invite { milestone: id("ms-k4p"), board: board("hub") }).is_blocker_ledger()
    );

    // What does not parse is refused before any check: ids, phases and digests out of form.
    for bad in [
        json!({"kind": "milestone", "op": "activate", "milestone": "ms-x"}),
        json!({"kind": "milestone", "op": "freeze", "milestone": "ms-k4p"}),
        json!({"kind": "board_focus", "op": "set_policy", "board": "Web", "spillover": true, "backlog": false}),
        json!({"kind": "milestone", "op": "launch", "milestone": "ms-k4p"}),
    ] {
        assert!(serde_json::from_value::<TaskOp>(bad.clone()).is_err(), "{bad}");
    }
    let snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
    let mut phase = snapshot.clone();
    phase["milestone"]["phase"] = json!("released");
    assert!(serde_json::from_value::<MilestoneSnapshot>(phase).is_err());
    let mut rank = snapshot;
    rank["boards"][0]["tasks"][1]["dispatch_rank"] = json!(2);
    assert!(serde_json::from_value::<MilestoneSnapshot>(rank).is_err(), "a rank reads as its name, not its number");

    let show = |on: Option<&str>, limit, cursor: Option<&str>| {
        TaskReadOp::ShowMilestone(ShowMilestoneQuery {
            milestone: id("ms-k4p"),
            board: on.map(board),
            task_scope: MilestoneTaskScope::Open,
            cursor: cursor.map(str::to_owned),
            limit,
        })
        .check()
    };
    assert_eq!(show(Some("ants"), Some(200), Some("ants:ants-a2")), Ok(()));
    for (limit, cursor) in [
        (Some(0), None),
        (Some(501), None),
        (None, Some("web:web-w4")),
        (None, Some("ants:web-w4")),
        (None, Some("ants-a2")),
    ] {
        assert!(
            matches!(show(Some("ants"), limit, cursor), Err(TaskReadDenial::Invalid { .. })),
            "{limit:?} {cursor:?}"
        );
    }
    let unboarded = show(None, None, Some("ants:ants-a2"));
    assert!(matches!(unboarded, Err(TaskReadDenial::Invalid { .. })), "a cursor pages the one board it names");
    let list = |limit| TaskReadOp::ListMilestones(ListMilestonesQuery { limit, ..Default::default() }).check();
    assert!(list(Some(201)).is_err() && list(Some(0)).is_err() && list(None).is_ok());
    let preview = |tasks: Vec<&str>| {
        TaskReadOp::RemovalPreview {
            milestone: id("ms-k4p"),
            tasks: tasks.into_iter().map(|t| t.parse().unwrap()).collect(),
            request_exclusion: false,
        }
        .check()
    };
    assert!(
        preview(vec!["ants-a4"]).is_ok() && preview(vec![]).is_err() && preview(vec!["ants-a4", "ants-a4"]).is_err()
    );
    assert_eq!(
        parse_task_cursor(&task_cursor(&"hub-h2".parse().unwrap())),
        Some((board("hub"), "hub-h2".parse().unwrap()))
    );
}

fn at(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

#[test]
fn a_board_with_no_focus_writes_and_orders_as_before() {
    // A queue entry, a task and a close written before milestones read the same and write back byte for byte.
    let due = json!({
        "task": "sq-1rm", "holder": {"kind": "ant", "ant": "dev-a"}, "reason": "ready", "priority": 2,
        "created_at": "2026-12-14T09:00:00Z", "since": "2026-12-14T09:00:00Z"
    });
    let read: TaskDue = exact_value(&due);
    assert_eq!((read.dispatch_rank, read.focus_seq), (0, 0));
    let close = json!({"op": "closed", "resolution": "done", "reason": "merged as #7"});
    let read: TaskChange = exact_value(&close);
    assert_eq!(read, TaskChange::closed(Resolution::Done, "merged as #7", None));
    let stalled = json!({"op": "stalled", "reason": "nothing moved"});
    assert_eq!(
        exact_value::<TaskChange>(&stalled),
        TaskChange::Stalled { reason: "nothing moved".to_owned(), focus_seq: None }
    );

    // With every rank 0, as no milestone orders dispatch, the order is fired waits, then priority, age and id.
    let entry = |task: &str, priority, created: &str, reason| TaskDue {
        task: task.parse().unwrap(),
        holder: Assignee::Ant { ant: "dev-a".parse().unwrap() },
        reason,
        priority,
        created_at: at(created),
        kind: TaskKind::Task,
        area: None,
        thread: None,
        since: at(created),
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    let mut due = vec![
        entry("sq-c", 1, "2026-12-14T09:00:00Z", DueReason::Ready),
        entry("sq-a", 2, "2026-12-14T08:00:00Z", DueReason::Ready),
        entry("sq-b", 1, "2026-12-14T08:00:00Z", DueReason::Ready),
        entry("sq-d", 4, "2026-12-14T07:00:00Z", DueReason::WaitFired),
    ];
    due.sort_by(due_order);
    let order: Vec<&str> = due.iter().map(|d| d.task.as_str()).collect();
    assert_eq!(order, ["sq-d", "sq-b", "sq-c", "sq-a"]);

    // Ranked unfocused, as a board with no focus is once milestones order dispatch, P1-P4 keep that order too.
    let mut ranked = due.clone();
    for d in &mut ranked {
        d.dispatch_rank = if d.priority == 0 { DispatchRank::P0 } else { DispatchRank::Unfocused }.as_u8();
    }
    ranked.sort_by(due_order);
    assert_eq!(ranked.iter().map(|d| d.task.as_str()).collect::<Vec<_>>(), order);
    // A focused board's blocker comes before an earlier, higher-priority task of its backlog.
    let mut blocker = entry("sq-z", 3, "2026-12-14T10:00:00Z", DueReason::Ready);
    blocker.dispatch_rank = DispatchRank::BlockerOrPrereq.as_u8();
    let mut backlog = entry("sq-y", 1, "2026-12-14T06:00:00Z", DueReason::Ready);
    backlog.dispatch_rank = DispatchRank::Backlog.as_u8();
    assert_eq!(due_order(&blocker, &backlog), Ordering::Less);
}

#[test]
fn a_close_as_a_duplicate_is_checked_and_moves_the_graph() {
    let draft = TaskDraft::new("Port the fields", 2);
    let created = TaskEvent {
        task: "sq-a".parse().unwrap(),
        by: "quang".parse().unwrap(),
        at: at("2026-12-14T09:00:00Z"),
        fence: None,
        request: None,
        change: TaskChange::Created { draft },
    };
    let base = Task::fold([(5, &created)]).unwrap().unwrap();
    assert_eq!(base.graph_seq, 5, "a creation settles the graph sequence");
    let close = |duplicate: CloseDuplicate, resolution| {
        let change = TaskChange::Closed { resolution, reason: "a duplicate".to_owned(), verdict: None, duplicate };
        let event = TaskEvent { change, at: at("2026-12-14T10:00:00Z"), ..created.clone() };
        Task::fold([(5, &created), (9, &event)])
    };
    let of =
        |original: &str| CloseDuplicate { duplicate_of: Some(original.parse().unwrap()), ..CloseDuplicate::default() };
    let closed = close(of("sq-b"), Resolution::Done).unwrap().unwrap();
    assert_eq!((closed.state, closed.graph_seq), (TaskState::Done, 9));
    for (duplicate, resolution) in [
        (of("sq-a"), Resolution::Done),
        (of("sq-b"), Resolution::Failed),
        (CloseDuplicate { request_exclusion: true, ..CloseDuplicate::default() }, Resolution::Done),
        (CloseDuplicate { removal_preview_digest: Some("sha256:1".to_owned()), ..of("sq-b") }, Resolution::Done),
    ] {
        assert!(matches!(close(duplicate.clone(), resolution), Err(TaskRefusal::Invalid { .. })), "{duplicate:?}");
    }
    // A note moves nothing in the graph; the wire form of a close as duplicate is flat.
    let noted = TaskEvent { change: TaskChange::Noted { note: "later".to_owned() }, ..created.clone() };
    assert_eq!(Task::fold([(5, &created), (7, &noted)]).unwrap().unwrap().graph_seq, 5);
    // A record stored before the graph sequence existed still replays; one naming another sequence does not.
    let mut record = TaskRecord { task: base, event: created.clone() };
    assert!(record.matches_replay(5, None));
    record.task.graph_seq = 0;
    assert!(record.matches_replay(5, None), "a record of an earlier release");
    record.task.graph_seq = 4;
    assert!(!record.matches_replay(5, None));
    // The removal watches the keeper keeps waiting on a record beside its event replay as stored.
    record.task.graph_seq = 5;
    record.task.pending_removal_watches.push(ants_proto::PendingRemovalWatch {
        milestone: "ms-abc".parse().unwrap(),
        removal_seq: 3,
        pr_url: "https://hub.example/quang/ants#1".to_owned(),
        link_seq: 5,
        merged: None,
    });
    assert!(record.matches_replay(5, None), "a link joining a removal's watch");
    let written = serde_json::to_value(TaskChange::Closed {
        resolution: Resolution::Done,
        reason: "dup".to_owned(),
        verdict: None,
        duplicate: CloseDuplicate { request_exclusion: true, ..of("sq-b") },
    })
    .unwrap();
    assert_eq!(
        written,
        json!({"op": "closed", "resolution": "done", "reason": "dup", "duplicate_of": "sq-b", "request_exclusion": true})
    );
}

#[test]
fn a_duplicate_s_dependents_move_onto_the_original() {
    let blocks = |on: &str| Dependency { kind: DepKind::Blocks, on: on.parse().unwrap() };
    let with = |deps: Vec<Dependency>| {
        let mut draft = TaskDraft::new("Depends", 2);
        draft.deps = deps;
        TaskEvent {
            task: "sq-x".parse().unwrap(),
            by: "keeper".parse().unwrap(),
            at: at("2026-12-14T09:00:00Z"),
            fence: None,
            request: None,
            change: TaskChange::Created { draft },
        }
    };
    let replace = |created: &TaskEvent| {
        let change = TaskChange::DuplicateDepReplaced { from: "sq-d".parse().unwrap(), to: "sq-o".parse().unwrap() };
        Task::fold([(1, created), (2, &TaskEvent { change, ..created.clone() })])
    };
    let moved = replace(&with(vec![blocks("sq-d")])).unwrap().unwrap();
    assert_eq!((moved.deps, moved.graph_seq), (vec![blocks("sq-o")], 2));
    let related = Dependency { kind: DepKind::Related, on: "sq-o".parse().unwrap() };
    let upgraded = replace(&with(vec![blocks("sq-d"), related])).unwrap().unwrap();
    assert_eq!(upgraded.deps, vec![blocks("sq-o")]);
    let coalesced = replace(&with(vec![blocks("sq-d"), blocks("sq-o")])).unwrap().unwrap();
    assert_eq!(coalesced.deps, vec![blocks("sq-o")]);
    let parent = Dependency { kind: DepKind::ParentChild, on: "sq-o".parse().unwrap() };
    assert!(replace(&with(vec![blocks("sq-d"), parent])).is_err(), "blocked by its parent is a cycle");
    assert!(replace(&with(vec![])).is_err(), "nothing to move");

    // What a close as a duplicate leaves pending rides on its event and stays on the task until settled, once.
    let pending =
        PendingDuplicate { original: "sq-o".parse().unwrap(), close_seq: 2, moves: Vec::new(), milestone: None };
    let mut close = TaskChange::closed(Resolution::Done, "a duplicate", None);
    if let TaskChange::Closed { duplicate, .. } = &mut close {
        duplicate.duplicate_of = Some("sq-o".parse().unwrap());
        duplicate.pending = Some(Box::new(pending.clone()));
    }
    let created = with(vec![]);
    let closed = TaskEvent { change: close, ..created.clone() };
    let held = Task::fold([(1, &created), (2, &closed)]).unwrap().unwrap();
    assert_eq!(held.pending_duplicate.as_deref(), Some(&pending));
    let settle = TaskEvent { change: TaskChange::DuplicateSettled { skipped: Vec::new() }, ..created.clone() };
    let settled = Task::fold([(1, &created), (2, &closed), (3, &settle)]).unwrap().unwrap();
    assert_eq!(settled.pending_duplicate, None);
    assert!(Task::fold([(1, &created), (2, &closed), (3, &settle), (4, &settle)]).is_err(), "settled once");
}
