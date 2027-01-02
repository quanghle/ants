//! Snapshots of tasks: a task as folded from its log, its events and every change, the boards, the requests to the
//! keeper and its answers, every refusal, the queue's entries and why a task is not ready.

use super::*;

fn tid(id: &str) -> TaskId {
    id.parse().unwrap()
}

#[test]
fn result_responsibility_and_actions_round_trip() {
    let url = "https://hub.example/quang/ants#7";
    let responsibility = ResultResponsibility {
        url: url.to_owned(),
        handoff: Some(tid("sq-next")),
        hold: Some(ResultHold { reason: "after parent lands".to_owned(), until: at(50) }),
        abandoned: Some("explicitly abandoned".to_owned()),
        resumed: true,
    };
    let encoded = serde_json::to_value(&responsibility).unwrap();
    assert_eq!(encoded["handoff"], "sq-next");
    assert_eq!(encoded["hold"]["until"], "2025-01-01T12:50:00Z");
    assert_eq!(encoded["resumed"], true);
    let decoded: ResultResponsibility = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, responsibility);
    let mut task = TaskDraft::new("result history", 2).task(tid("sq-a"), &user("lead"), at(1)).unwrap();
    task.result_responsibilities.push(responsibility);
    let encoded = serde_json::to_value(&task).unwrap();
    assert_eq!(encoded["result_responsibilities"][0]["resumed"], true);
    let decoded: Task = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.result_for(url).unwrap().handoff, Some(tid("sq-next")));
    for action in [
        ResultAction::Handoff { task: tid("sq-next") },
        ResultAction::Hold { reason: "after parent lands".to_owned(), until: at(50) },
        ResultAction::Resume,
        ResultAction::Abandon { reason: "explicitly abandoned".to_owned() },
    ] {
        let change = TaskChange::ResultResponsibility { url: url.to_owned(), action };
        let encoded = serde_json::to_value(&change).unwrap();
        assert_eq!(encoded["op"], "result_responsibility");
        assert_eq!(serde_json::from_value::<TaskChange>(encoded).unwrap(), change);
    }
}

fn draft() -> TaskDraft {
    TaskDraft {
        title: "Port the tab bar".to_owned(),
        body: "Port it from squid.".to_owned(),
        acceptance: "Its tests pass in Chromium and WebKit.".to_owned(),
        kind: TaskKind::Task,
        priority: 1,
        area: Some("navigation".to_owned()),
        assignee: Some(Assignee::Ant { ant: user("dev-a") }),
        deps: vec![Dependency { kind: DepKind::Blocks, on: tid("sq-1rm") }],
        defer_until: Some(at(30)),
        links: vec![Link::Branch { name: "nav/tab-bar".to_owned() }],
        origin: Some(thread()),
        untrusted: false,
        review: None,
        no_trail: true,
        recoverable: true,
    }
}

fn wait_spec() -> WaitSpec {
    WaitSpec {
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some("udp/solid-squid#7".to_owned()),
        deadline: at(50),
    }
}

fn supplied_wait() -> Wait {
    Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Input,
        on: Some("alice".to_owned()),
        deadline: at(50),
        fence: 12,
        set_at: at(5),
        revision: Some(32),
        fired: Some(WaitFiring {
            outcome: WaitOutcome::Supplied,
            at: at(6),
            supplier: Some(user("lead")),
            output: Some("assets/icon.svg".to_owned()),
        }),
    }
}

#[test]
fn told_pull_request_blockers_round_trip_on_the_stored_wait() {
    let mut wait = supplied_wait();
    wait.kind = WaitKind::PullRequest;
    wait.told_blockers = vec!["checks failing: test".into()];
    let encoded = serde_json::to_value(&wait).unwrap();
    assert_eq!(encoded["told_blockers"], serde_json::json!(["checks failing: test"]));
    assert_eq!(serde_json::from_value::<Wait>(encoded).unwrap(), wait);
    let mut old = serde_json::to_value(&wait).unwrap();
    old.as_object_mut().unwrap().remove("told_blockers");
    assert!(serde_json::from_value::<Wait>(old).unwrap().told_blockers.is_empty());
}

#[test]
fn a_task_as_folded_from_its_log() {
    let task = Task {
        id: tid("sq-1rm.2"),
        title: "Port the tab bar".to_owned(),
        body: "Port it from squid.".to_owned(),
        acceptance: "Its tests pass in Chromium and WebKit.".to_owned(),
        kind: TaskKind::Bug,
        priority: 1,
        area: Some("navigation".to_owned()),
        assignee: Some(Assignee::Ant { ant: user("dev-a") }),
        deps: vec![
            Dependency { kind: DepKind::Blocks, on: tid("sq-1rm.1") },
            Dependency { kind: DepKind::ParentChild, on: tid("sq-epic") },
            Dependency { kind: DepKind::DiscoveredFrom, on: tid("sq-x") },
            Dependency { kind: DepKind::Related, on: tid("sq-y") },
        ],
        state: TaskState::Waiting,
        defer_until: Some(at(30)),
        reason: Some("waits for review".to_owned()),
        threads: vec![TaskThread {
            assignee: Assignee::Ant { ant: user("dev-a") },
            thread: thread(),
            channel: Some(channel()),
        }],
        links: vec![
            Link::Branch { name: "nav/tab-bar".to_owned() },
            Link::PullRequest {
                url: "https://dev.quangle.net/udp/solid-squid/pulls/7".to_owned(),
                number: Some(7),
                merged: None,
            },
            Link::External { system: "bd".to_owned(), id: "solid-squid-zrno.93".to_owned(), url: None },
            Link::Reference { label: "Design draft".to_owned(), url: "https://example.com/design".to_owned() },
        ],
        attempt: Some(Attempt {
            fence: 12,
            ant: user("dev-a"),
            thread: thread(),
            machine: machine(),
            started_at: at(3),
            branch: Some(Branch { name: "nav/tab-bar".to_owned(), unpushed: true }),
            ended: Some(Ending { end: AttemptEnd::Stalled, at: at(9) }),
            trails: AttemptTrails::Required,
            trail_runs: vec![run()],
            no_trail: Some(NoTrail { reason: "no saved trail builds a tab bar".to_owned(), untrusted: true }),
        }),
        attempts: 2,
        misses: 1,
        wait: Some(supplied_wait()),
        origin: Some(other_thread()),
        untrusted: true,
        accepted: Some(Acceptance { by: user("lead"), at: at(2) }),
        review: None,
        no_trail: true,
        recoverable: true,
        verdict: None,
        duplicate_of: None,
        created_by: user("lead"),
        created_at: at(1),
        updated_at: at(9),
        graph_seq: 0,
        priority_seq: 0,
        pending_removal_watches: Vec::new(),
        pending_duplicate: None,
        result_responsibility: None,
        result_responsibilities: Vec::new(),
    };
    snap("task", &task);
    let assignees = [
        Assignee::Ant { ant: user("dev-a") },
        Assignee::Team { team: user("backend") },
        Assignee::Human { human: user("alice") },
    ];
    snap("task_assignees", &assignees.to_vec());
    let review = ReviewOf {
        standing: None,
        aspect: "code".to_owned(),
        head: Some("4f2a9c1".to_owned()),
        pull_request: Some("https://github.com/acme/nav/pull/7".to_owned()),
        round: at(5),
    };
    snap("task_review", &review);
    snap("task_review_verdicts", &vec![ReviewVerdict::Approve, ReviewVerdict::Changes]);
    let rules = vec![
        AttemptTrails::Required,
        AttemptTrails::Exempt { by: TrailExemption::Kind },
        AttemptTrails::Exempt { by: TrailExemption::Task },
        AttemptTrails::Exempt { by: TrailExemption::Ant },
        AttemptTrails::Exempt { by: TrailExemption::Colony },
    ];
    snap("task_trail_rules", &rules);
}

#[test]
fn a_board_and_its_review_policy() {
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "solid-squid".to_owned(),
        description: Some("The Solid port of squid.".to_owned()),
        team: user("backend"),
        owner: user("alice"),
        created_by: user("alice"),
        created_at: at(0),
        paused: Some(BoardPause { by: user("alice"), at: at(4) }),
        reviews: vec![
            ReviewRule {
                aspect: "architecture".to_owned(),
                by: Assignee::Ant { ant: user("impa") },
                alternate: Some(Assignee::Ant { ant: user("zelda") }),
            },
            ReviewRule { aspect: "code".to_owned(), by: Assignee::Team { team: user("backend") }, alternate: None },
            ReviewRule { aspect: "design".to_owned(), by: Assignee::Human { human: user("alice") }, alternate: None },
        ],
        channel: Some(channel()),
    };
    snap("task_board", &board);
}

#[test]
fn task_events_and_every_change() {
    let changes = vec![
        TaskChange::Created { draft: draft() },
        TaskChange::Edited {
            title: Some("Port the tab bar again".to_owned()),
            body: Some("Again.".to_owned()),
            acceptance: Some("It passes.".to_owned()),
            kind: Some(TaskKind::Review),
            no_trail: Some(false),
        },
        TaskChange::Prioritized { priority: 0 },
        TaskChange::AreaSet { area: Some("layout".to_owned()) },
        TaskChange::Assigned { recoverable: false, to: Some(Assignee::Team { team: user("backend") }) },
        TaskChange::Assigned { recoverable: true, to: Some(Assignee::Ant { ant: user("dev-a") }) },
        TaskChange::Recovered { reason: "dev-a is paused".to_owned() },
        TaskChange::DependencyAdded { dep: Dependency { kind: DepKind::Blocks, on: tid("sq-b") } },
        TaskChange::DependencyRemoved { dep: Dependency { kind: DepKind::Related, on: tid("sq-c") } },
        TaskChange::Deferred { until: at(40) },
        TaskChange::Undeferred,
        TaskChange::AttemptStarted {
            ant: user("dev-a"),
            thread: thread(),
            machine: machine(),
            trails: AttemptTrails::Exempt { by: TrailExemption::Ant },
            channel: Some(channel()),
            focus_seq: None,
        },
        TaskChange::AttemptTrailRun { run: run() },
        TaskChange::AttemptNoTrail { reason: "read the diff".to_owned() },
        TaskChange::AttemptLost,
        TaskChange::AttemptInterrupted,
        TaskChange::AttemptBranch { branch: Branch { name: "nav/tab-bar".to_owned(), unpushed: false } },
        TaskChange::WaitSet { wait: wait_spec() },
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None },
        TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by: Some(user("quang")) },
        TaskChange::WaitMarked { blockers: vec!["checks failing: test".into()] },
        TaskChange::InputSupplied { revision: 32, input: "assets/icon.svg".to_owned() },
        TaskChange::Released { reason: "not my area".to_owned(), to: Some(Assignee::Ant { ant: user("lead") }) },
        TaskChange::Stalled { reason: "the build hangs".to_owned(), focus_seq: None },
        TaskChange::closed(Resolution::Done, "merged as #7", None),
        TaskChange::closed(Resolution::Failed, "cannot be done", None),
        TaskChange::closed(Resolution::Done, "rename the module", Some(ReviewVerdict::Changes)),
        TaskChange::Reopened { reason: Some("it regressed".to_owned()) },
        TaskChange::Linked { link: Link::Branch { name: "nav/tab-bar".to_owned() } },
        TaskChange::Unlinked { link: Link::Branch { name: "nav/old".to_owned() } },
        TaskChange::LinkReplaced {
            from: Link::PullRequest {
                url: "https://hub.example/acme/nav/pulls/7".to_owned(),
                number: Some(7),
                merged: None,
            },
            to: Link::PullRequest {
                url: "https://hub.example/acme/nav#7".to_owned(),
                number: Some(7),
                merged: Some(MergedPull { head: Some("4f2a9c1".to_owned()), merge: Some("9a8b7c6".to_owned()) }),
            },
        },
        TaskChange::ReferenceRemoved { url: "https://example.com/design".to_owned() },
        TaskChange::Noted { note: "found the cause".to_owned() },
        TaskChange::Accepted,
        TaskChange::ReviewAsked {
            head: Some("4f2a9c1".to_owned()),
            pull_request: Some("https://github.com/acme/nav/pull/7".to_owned()),
            reviewer: Some(Assignee::Ant { ant: user("zelda") }),
            round: at(5),
        },
    ];
    snap("task_changes", &changes);
    let event = TaskEvent {
        task: tid("sq-1rm.2"),
        by: user("dev-a"),
        at: at(5),
        fence: Some(12),
        request: Some(id(1)),
        change: TaskChange::WaitSet { wait: wait_spec() },
    };
    snap("task_event", &event);
}

#[test]
fn task_requests_and_answers() {
    let request = TaskRequest {
        id: id(1),
        by: user("alice"),
        human: true,
        webhook: false,
        op: TaskOp::Change { task: tid("sq-a"), change: TaskChange::AttemptLost },
        fence: Some(12),
        last: Some(40),
        thread_id: Some(thread()),
        requested_at: at(1),
        expires_at: at(2),
        admin_proof: Some(admin_proof()),
        answer_evidence: None,
    };
    snap("task_request", &request);
    let answered =
        TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by: Some(user("carol")) };
    let evidence = PersonAnswerEvidence {
        carrier: AnswerCarrier::Envelope { to: user("dev-a") },
        message_id: id(3),
        thread_id: thread(),
        from: user("carol"),
        sent_at: at(1),
        text_sha256: "a".repeat(64),
        meta_sha256: "b".repeat(64),
        proof: admin_proof(),
    };
    let posted =
        PersonAnswerEvidence { carrier: AnswerCarrier::ChannelPost { channel: channel() }, ..evidence.clone() };
    snap("answer_carrier_post", &posted.carrier);
    snap(
        "task_request_answer_evidence",
        &TaskRequest {
            by: user("dev-a"),
            human: false,
            op: TaskOp::Change { task: tid("sq-a"), change: answered },
            admin_proof: None,
            answer_evidence: Some(Box::new(evidence)),
            ..request.clone()
        },
    );
    let untrusted = TaskDraft { untrusted: true, assignee: None, ..draft() };
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: untrusted };
    snap(
        "task_request_webhook",
        &TaskRequest {
            human: false,
            webhook: true,
            by: user("ci"),
            op: create,
            fence: None,
            last: None,
            admin_proof: None,
            ..request
        },
    );
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: Some(tid("sq-1rm")), draft: draft() };
    snap("task_op_create", &create);
    let outcomes = vec![
        TaskOutcome::Applied { task: tid("sq-1rm.3"), last: 41 },
        TaskOutcome::Changed { task: tid("sq-a") },
        TaskOutcome::Refused { refusal: TaskRefusal::Busy { task: tid("sq-a") } },
    ];
    let replies: Vec<TaskReply> =
        outcomes.into_iter().map(|outcome| TaskReply { request_id: id(1), by: user("alice"), outcome }).collect();
    snap("task_replies", &replies);
    let refusals = vec![
        TaskRefusal::NoSuchTask { task: tid("sq-a") },
        TaskRefusal::NoSuchBoard { board: "zz".parse().unwrap() },
        TaskRefusal::TaskExists { task: tid("sq-a") },
        TaskRefusal::NotAllowed { by: user("dev-b"), what: "change sq-a".to_owned() },
        TaskRefusal::WrongState { task: tid("sq-a"), state: TaskState::Done, why: "it is closed".to_owned() },
        TaskRefusal::Cycle { path: vec![tid("sq-a"), tid("sq-b"), tid("sq-a")] },
        TaskRefusal::LiveAttempt { task: tid("sq-a"), fence: 12 },
        TaskRefusal::NoLiveAttempt { task: tid("sq-a") },
        TaskRefusal::BoardPaused { board: "sq".parse().unwrap(), by: user("alice"), since: at(4) },
        TaskRefusal::Stale { task: tid("sq-a"), fence: 9, live: Some(12) },
        TaskRefusal::NotReady {
            task: tid("sq-a"),
            reasons: vec![
                NotReady::State { state: TaskState::Active },
                NotReady::Deferred { until: at(30) },
                NotReady::BlockedBy { task: tid("sq-b"), state: TaskState::Stalled },
                NotReady::MissingBlocker { task: tid("sq-zz") },
                NotReady::OpenChild { task: tid("sq-a.1"), state: TaskState::Deferred },
                NotReady::Stalled { misses: 3, why: Some("3 attempts ended lost or stalled".to_owned()) },
                NotReady::Triage,
            ],
        },
        TaskRefusal::NoLog,
        TaskRefusal::Unreadable { key: "sq.a".to_owned(), why: "no JSON".to_owned() },
        TaskRefusal::Busy { task: tid("sq-a") },
        TaskRefusal::Expired,
        TaskRefusal::Invalid { why: "a title of 300 characters".to_owned() },
        TaskRefusal::TrailNeeded { task: tid("sq-a") },
    ];
    snap("task_refusals", &refusals);
}

#[test]
fn what_is_due() {
    let due = |reason: DueReason, holder: Assignee| TaskDue {
        task: tid("sq-1rm.2"),
        holder,
        reason,
        priority: 1,
        created_at: at(1),
        kind: TaskKind::Task,
        area: Some("navigation".to_owned()),
        thread: Some(thread()),
        since: at(6),
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    let held = |reason: DueReason, wait: Option<WaitSpec>| TaskDue {
        fence: Some(12),
        wait,
        ..due(reason, Assignee::Ant { ant: user("dev-a") })
    };
    snap(
        "task_due",
        &vec![
            due(DueReason::Ready, Assignee::Ant { ant: user("dev-a") }),
            due(DueReason::Pool, Assignee::Team { team: user("backend") }),
            held(DueReason::WaitFired, Some(wait_spec())),
            held(DueReason::Running, None),
            held(DueReason::Parked, Some(wait_spec())),
            TaskDue {
                kind: TaskKind::Review,
                wait: Some(WaitSpec {
                    review_target: None,
                    kind: WaitKind::Review,
                    on: Some("4f2a9c1".to_owned()),
                    deadline: at(50),
                }),
                ..held(DueReason::Parked, None)
            },
        ],
    );
}

#[test]
fn blocker_ledger_operations_and_replies() {
    let batch_id = format!("blocker-batch:dev-a:{}", id(5));
    let key = BlockerReceiptKey {
        board: "sq".parse().unwrap(),
        recipient: user("dev-a"),
        tier: 0,
        incident_id: "wait_cycle:sq-a".to_owned(),
        episode_id: "3afe".to_owned(),
    };
    let item = BlockerBatchItem { key: key.clone(), line: "sq-a is in a wait cycle".to_owned() };
    let draft = BlockerBatchDraft { items: vec![item.clone()], overflow_count: 0 };
    let pending = PendingBlockerBatch {
        batch_id: batch_id.clone(),
        created_at: at(4),
        state: BlockerBatchState::Prepared,
        items: draft.items.clone(),
        overflow_count: 0,
        replaces: Some(format!("blocker-batch:dev-a:{}", id(4))),
    };
    let ops = [
        TaskOp::ReadBlockerLedger { boards: vec![key.board.clone()] },
        TaskOp::PrepareBlockerBatch { expected_generation: 2, expected_active: pending.replaces.clone(), batch: draft },
        TaskOp::MarkBatchDispatched { batch_id: batch_id.clone(), message_id: id(6) },
        TaskOp::TakeBlockerBatch { batch_id: batch_id.clone(), message_id: id(6) },
        TaskOp::SettleBlockerBatch { batch_id: batch_id.clone(), message_id: id(6) },
        TaskOp::AbandonBlockerBatch { batch_id: batch_id.clone(), message_id: id(6) },
        TaskOp::ResolveBlockerReceipt { key: key.clone() },
    ];
    snap("blocker_ledger_ops", &ops);
    let outcomes = [
        TaskOutcome::BlockerLedger {
            ledger: Box::new(BlockerLedger {
                generation: 3,
                receipts: vec![BlockerReceipt {
                    key,
                    first_alerted_at: at(3),
                    batch_id: format!("blocker-batch:dev-a:{}", id(4)),
                    resolved_at: Some(at(4)),
                    review_digest: None,
                    review_digest_at: None,
                }],
                active_batch: Some(PendingBlockerBatch {
                    state: BlockerBatchState::Accepted { owner_message_id: id(6), accepted_at: at(6) },
                    ..pending.clone()
                }),
            }),
        },
        TaskOutcome::BatchPrepared { batch: Box::new(pending) },
        TaskOutcome::LedgerChanged,
        TaskOutcome::BatchAccepted { items: vec![item], prompt_text: "- sq-a is in a wait cycle\n".to_owned() },
        TaskOutcome::BatchSuperseded,
        TaskOutcome::LedgerUpdated,
    ];
    snap("blocker_ledger_outcomes", &outcomes);
    snap("blocker_batch_dispatched", &BlockerBatchState::Dispatched { message_id: id(6), dispatched_at: at(5) });
    snap(
        "review_blocker_alert_op",
        &TaskOp::ClaimReviewBlockerAlert {
            task: "sq-a".parse().unwrap(),
            episode: "episode".into(),
            claim: true,
            escalate_after: Some(60),
            digest: Some(ReviewBlockerDigest { id: "digest:dev-a:123".into(), change: "missing".into() }),
        },
    );
    snap(
        "review_blocker_alert_outcome",
        &TaskOutcome::ReviewBlockerAlertClaimed {
            claimed: true,
            digest: Some(ReviewBlockerDigest { id: "digest:dev-a:123".into(), change: "missing".into() }),
        },
    );
    snap(
        "review_blocker_receipt",
        &BlockerReceipt {
            key: BlockerReceiptKey::for_missing_review(
                "sq".parse().unwrap(),
                user("dev-a"),
                0,
                &"sq-a".parse().unwrap(),
                "episode".into(),
            ),
            first_alerted_at: at(3),
            batch_id,
            resolved_at: Some(at(4)),
            review_digest: Some(ReviewBlockerDigest { id: "digest:dev-a:123".into(), change: "missing".into() }),
            review_digest_at: Some(at(5)),
        },
    );
}
