//! Snapshots of trails: their admin orders, runs and child runs, ratings, the map's records, control requests, limits and
//! answers.

use super::*;

#[test]
fn admin_orders_of_trails() {
    snap("admin_op_stop_trail", &AdminOp::StopTrail { run: run() });
    let limits = TrailLimits { steps: 100, wall_secs: 2 * 24 * 3600, ..TrailLimits::DEFAULT };
    snap("admin_op_resume_trail", &AdminOp::ResumeTrail { run: run(), limits: Some(limits) });
}

#[test]
fn older_run_headers_default_to_narrowing_and_the_untrusted_task_flag_is_explicit_only_when_true() {
    let mut value = serde_json::to_value(routed_run()).unwrap();
    assert!(value.get("untrusted_task").is_none());
    assert!(!serde_json::from_value::<TrailRun>(value.clone()).unwrap().untrusted_task);
    value["untrusted_task"] = serde_json::Value::Bool(true);
    let flagged: TrailRun = serde_json::from_value(value).unwrap();
    assert!(flagged.untrusted_task);
    assert_eq!(serde_json::to_value(flagged).unwrap()["untrusted_task"], true);
}

#[test]
fn run_rating_and_latest_end_evidence_are_optional_and_round_trip() {
    let mut value = serde_json::to_value(routed_run()).unwrap();
    assert!(value.get("rated_at").is_none() && value.get("last_end_at").is_none());
    let old: TrailRun = serde_json::from_value(value.clone()).unwrap();
    assert_eq!((old.rated_at, old.last_end_at), (None, None));
    value["rated_at"] = serde_json::to_value(at(8)).unwrap();
    value["last_end_at"] = serde_json::to_value(at(7)).unwrap();
    let rated: TrailRun = serde_json::from_value(value).unwrap();
    assert_eq!((rated.rated_at, rated.last_end_at), (Some(at(8)), Some(at(7))));
    let stored = serde_json::to_value(rated).unwrap();
    assert_eq!(stored["rated_at"], serde_json::to_value(at(8)).unwrap());
    assert_eq!(stored["last_end_at"], serde_json::to_value(at(7)).unwrap());
}

#[test]
fn trail_child_runs() {
    let child = TrailRun {
        run: "019a7d2e-0000-7000-8000-000000000007".parse().unwrap(),
        conductor: user("planner"),
        route: vec![TrailLeg {
            phases: Vec::new(),
            trail: Some("review".parse().unwrap()),
            local: false,
            at: None,
            script: "await agent('review it', ant='dev-a')".to_owned(),
            args: serde_json::json!({"pr": 7}),
            first_call: 0,
            started_at: at(4),
            steps: 1,
            via: LegVia::default(),
            outcome: None,
        }],
        owner: Some(user("alice")),
        thread: other_thread(),
        parent: Some(TrailParent { run: run(), call: 2, origin_thread: thread() }),
        spends_from: None,
        grants: Vec::new(),
        returns: Vec::new(),
        detours: Vec::new(),
        navigation: None,
        goal: None,
        explored: 0,
        origin: provider::Origin { by: provider::Starter::Human { user: user("alice") }, channel: Some(channel()) },
        untrusted_task: false,
        work_branch: None,
        limits: TrailLimits { steps: 20, ..TrailLimits::DEFAULT },
        state: RunState::Running,
        phase: None,
        steps: 1,
        turns: 1,
        started_at: at(4),
        updated_at: at(5),
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    };
    snap("trail_run_child", &child);
    let call = PendingCall {
        phase: None,
        call: 2,
        function: TrailFunction::Trail,
        args: serde_json::json!({"args": {"pr": 7}, "name": "review"}),
        to: user("planner"),
        thread: other_thread(),
        message: id(7),
        sent_at: at(4),
        sent: true,
        turn_budget: 0,
        retries: 0,
        asked: false,
    };
    assert_eq!(call.child(), Some(child.run), "a trail() call's message is its child run's id");
    snap("trail_child_call", &call);
}

/// A switch and return an ant asks of a run answering its step.
pub(super) fn route_change() -> RouteChange {
    RouteChange {
        kind: ChangeKind::SwitchAndReturn,
        trail: Some("bisect".parse().unwrap()),
        at: Some("narrow".to_owned()),
        state: Some(serde_json::json!({"test": "login"})),
        return_at: Some("report".to_owned()),
        reason: "flaky test, bisect first".to_owned(),
        run: Some(run()),
    }
}

/// The message waking a run's navigator at a fork of triage@classify.
pub(super) fn navigator_wake() -> NavigatorWake {
    NavigatorWake {
        run: run(),
        kind: NavigationKind::Fork,
        place: Some(Place { trail: "triage".parse().unwrap(), at: Some("classify".to_owned()) }),
        since: at(3),
    }
}

/// A navigator's answer going on to fix@patch.
pub(super) fn navigate() -> Navigate {
    Navigate {
        run: run(),
        since: at(3),
        action: NavigateAction::Go,
        trail: Some("fix".parse().unwrap()),
        at: Some("patch".to_owned()),
        state: Some(serde_json::json!({"issue": 7})),
        outcome: Some("bug".to_owned()),
        reason: "a bug the map says fix patches best".to_owned(),
    }
}

/// The run waiting on its navigator, lead, at a fork of its second leg, a detour under way.
fn navigation() -> Navigation {
    Navigation {
        kind: NavigationKind::Fork,
        navigator: user("lead"),
        leg: 1,
        call: Some(4),
        since: at(3),
        woken: true,
        detour: Some("019a7d2e-0000-7000-8000-000000000007".parse().unwrap()),
    }
}

/// A run that went from triage's start to release's review waypoint.
fn routed_run() -> TrailRun {
    TrailRun {
        run: run(),
        conductor: user("planner"),
        route: vec![
            TrailLeg {
                phases: Vec::new(),
                trail: Some("triage".parse().unwrap()),
                local: false,
                at: None,
                script: "await goto('release', at='review', state={'version': '1.2.0'})".to_owned(),
                args: serde_json::json!({"bug": 7}),
                first_call: 0,
                started_at: at(0),
                steps: 2,
                via: LegVia::default(),
                outcome: Some("fixed".to_owned()),
            },
            TrailLeg {
                phases: Vec::new(),
                trail: Some("release".parse().unwrap()),
                local: false,
                at: Some("review".to_owned()),
                script: "async def review(state):\n    return await agent(state['version'], ant='dev-a')".to_owned(),
                args: serde_json::json!({"version": "1.2.0"}),
                first_call: 3,
                started_at: at(2),
                steps: 1,
                via: LegVia {
                    kind: MoveKind::Goto,
                    by: Mover::Script,
                    reason: Some("the bug is fixed".to_owned()),
                    outcome: Some("fixed".to_owned()),
                },
                outcome: None,
            },
        ],
        owner: Some(user("alice")),
        thread: thread(),
        parent: None,
        spends_from: None,
        grants: Vec::new(),
        returns: vec![ReturnPoint {
            leg: 0,
            at: "report".to_owned(),
            by: user("dev-a"),
            reason: "flaky test, bisect first".to_owned(),
        }],
        navigation: Some(navigation()),
        goal: Some("ship the release".to_owned()),
        explored: 1,
        detours: vec![RunDetour {
            leg: 1,
            call: 3,
            trail: Some("lint".parse().unwrap()),
            by: user("dev-a"),
            reason: "style first".to_owned(),
            run: "019a7d2e-0000-7000-8000-000000000007".parse().unwrap(),
            nested: true,
            result: Some("done: clean".to_owned()),
        }],
        origin: provider::Origin { by: provider::Starter::Human { user: user("alice") }, channel: Some(channel()) },
        untrusted_task: false,
        work_branch: Some(WorkBranch { name: format!("ants/dev-a/{}", other_thread()), by: user("dev-a") }),
        limits: TrailLimits { steps: 20, ..TrailLimits::DEFAULT },
        state: RunState::Done { result: serde_json::json!({"tag": "v1.2.0"}) },
        phase: Some("review".to_owned()),
        steps: 3,
        turns: 5,
        started_at: at(0),
        updated_at: at(9),
        ended_at: Some(at(9)),
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

#[test]
fn a_route_reads_with_its_moves_and_detours_or_its_legs_alone() {
    let header = routed_run();
    assert_eq!(
        header.route_text(),
        "triage -[fixed: the bug is fixed]-> release@review (detour lint by dev-a: style first)"
    );
    assert_eq!(header.legs_text(), "triage -> release@review");
}

/// A run's session with a call pending, one queued, one sent anew and a route change held with its step's answer.
fn trail_session() -> TrailSession {
    TrailSession {
        session: r#"{"monty":"dump"}"#.to_owned(),
        dump: None,
        pending: vec![PendingCall {
            phase: None,
            call: 3,
            function: TrailFunction::Agent,
            args: serde_json::json!(["dev-a", "review it"]),
            to: user("dev-a"),
            thread: other_thread(),
            message: id(5),
            sent_at: at(4),
            sent: true,
            turn_budget: 4,
            retries: 1,
            asked: false,
        }],
        queued: vec![QueuedCall {
            phase: None,
            call: 4,
            function: TrailFunction::Human,
            args: serde_json::json!(["ship it?"]),
        }],
        anew: vec![2],
        changes: vec![HeldChange {
            call: 3,
            by: user("dev-a"),
            thread: other_thread(),
            change: route_change(),
            answer: Some(JournalEntry {
                call: 3,
                function: TrailFunction::Agent,
                args: serde_json::json!(["dev-a", "review it"]),
                answer: CallAnswer::Ok(serde_json::json!("flaky")),
            }),
        }],
    }
}

#[test]
fn trails() {
    snap(
        "envelope_step",
        &Envelope { from: user("planner"), to: user("dev-a"), ..plain_envelope().as_step(trail_step()) },
    );
    let saved = SavedTrail {
        name: "release".parse().unwrap(),
        description: "Cut a release".to_owned(),
        phases: vec!["build".to_owned(), "review".to_owned()],
        places: vec![
            TrailPlace {
                at: Some("build".to_owned()),
                spec: PlaceSpec {
                    description: "Builds the release".to_owned(),
                    takes: Some("the version".to_owned()),
                    outcomes: [("built", "the artifacts are up"), ("broken", "the build failed")]
                        .map(|(name, meaning)| (name.to_owned(), meaning.to_owned()))
                        .into(),
                    freehand: None,
                },
            },
            TrailPlace {
                at: Some("review".to_owned()),
                spec: PlaceSpec {
                    description: "Reviews the release notes".to_owned(),
                    freehand: Some("Read the notes and fix what reads badly.".to_owned()),
                    ..PlaceSpec::default()
                },
            },
        ],
        script: "agent('dev-a', 'build it')".to_owned(),
        saved_by: Saver::Human { user: user("alice") },
        saved_from: None,
        saved_at: at(0),
    };
    snap("saved_trail", &saved);
    snap(
        "saved_trail_by_ant",
        &SavedTrail { saved_by: Saver::Ant { user: user("dev-a") }, saved_from: Some(run()), ..saved },
    );
    let header = routed_run();
    snap("trail_run", &header);
    let mut newer = serde_json::to_value(&header).unwrap();
    newer["paused_at"] = serde_json::json!("2025-01-01T12:05:00Z");
    assert_eq!(serde_json::from_value::<TrailRun>(newer).unwrap(), header, "unknown fields are additions");
    let past_wall = RunState::Failed {
        error: "past its wall time limit of 2 seconds while stopped by alice".to_owned(),
        limit: Some(RunLimit::Wall),
        stopped: Some(user("alice")),
    };
    let states = [
        (RunState::Running, None),
        (RunState::Waiting, None),
        (RunState::Stopped { by: user("alice") }, Some(at(7))),
        (RunState::Failed { error: "steps limit of 20 reached".to_owned(), limit: None, stopped: None }, None),
        (past_wall, Some(at(7))),
    ];
    let runs: Vec<_> = states
        .into_iter()
        .map(|(state, stopped_at)| TrailRun { state, ended_at: None, stopped_at, ..header.clone() })
        .collect();
    snap("trail_run_states", &runs);
    snap("trail_session", &trail_session());
    let args = serde_json::json!(["dev-a", "build it"]);
    let answer = |call, answer| JournalEntry { call, function: TrailFunction::Agent, args: args.clone(), answer };
    let refused = JournalEntry {
        call: 3,
        function: TrailFunction::Goto,
        args: serde_json::json!({"state": 7, "trail": "triage"}),
        answer: CallAnswer::Error("the run entered trail triage at its start before".to_owned()),
    };
    snap(
        "journal_entries",
        &[
            answer(1, CallAnswer::Ok(serde_json::json!({"ok": true}))),
            answer(2, CallAnswer::Error("dev-a is not an ant".to_owned())),
            refused,
        ],
    );
    snap("trail_run_index", &TrailRunIndex { runs: vec![run()] });
    let limits: TrailLimits = parse(r#"{"steps": 10}"#);
    assert_eq!(limits, TrailLimits { steps: 10, ..TrailLimits::DEFAULT }, "missing limits take their defaults");
}

#[test]
fn public_trail_run_details_and_map_place() {
    use ants_proto::api::{TrailMapPlace, TrailMapProposal, TrailRunPending};
    let session = trail_session();
    snap(
        "trail_run_pending",
        &TrailRunPending { pending: session.pending, queued: session.queued, changes: session.changes },
    );
    snap(
        "trail_journal_page",
        &ants_proto::api::Page {
            items: vec![JournalEntry {
                call: 1,
                function: TrailFunction::Agent,
                args: serde_json::json!({"prompt":"read"}),
                answer: CallAnswer::Ok(serde_json::json!("done")),
            }],
            next_cursor: Some("Mg".into()),
        },
    );
    let place = Place { trail: "release".parse().unwrap(), at: Some("review".into()) };
    let tip = TrailTip {
        trail: place.trail.clone(),
        id: "tip23456".parse().unwrap(),
        writer: user("dev-a"),
        text: "read the notes".into(),
        tip_key: Some(fork_tip_key(&place)),
        run: run(),
        script: script_sha256("1"),
        written_at: at(4),
        retired: None,
    };
    let proposal = MapProposal {
        finding: "3.1".into(),
        kind: ProposalKind::Pave,
        places: vec![place.clone()],
        summary: "script this move".into(),
        state: ProposalState::Proposed,
        reason: Some("proven".into()),
        since: at(3),
        humans: true,
    };
    snap(
        "trail_map_place",
        &TrailMapPlace {
            place,
            description: "Reviews the release notes".into(),
            tips: vec![tip],
            proposals: vec![TrailMapProposal { ant: user("planner"), dream: 3, proposal }],
        },
    );
}

#[test]
fn trail_tips() {
    let tip = TrailTip {
        trail: "release".parse().unwrap(),
        id: "k3f7q2ab".parse().unwrap(),
        writer: user("dev-a"),
        text: "Run the migrations before the smoke tests.".to_owned(),
        tip_key: Some("review".to_owned()),
        run: run(),
        script: script_sha256("agent('dev-a', 'build it')"),
        written_at: at(3),
        retired: None,
    };
    let vote = TipVote {
        voter: user("dev-b"),
        verdict: TipVerdict::Wrong,
        reason: Some("changed".into()),
        text: tip.text_sha256(),
        script: Some(script_sha256("new script")),
        at: at(5),
    };
    let retirement = TipRetired { by: Some(user("alice")), at: at(9) };
    let board = TipBoard::new(
        tip.trail.clone(),
        [
            (tip.key(), serde_json::to_vec(&tip).unwrap()),
            (tip.vote_key(&vote.voter), serde_json::to_vec(&vote).unwrap()),
            (tip.retired_key(), serde_json::to_vec(&retirement).unwrap()),
        ],
    );
    let ranked = board.ranked(at(10), Some(&script_sha256("new script"))).remove(0);
    snap("ranked_tip", &RankedTip::from(ranked));
    snap(
        "trail_tip",
        &TrailTip {
            trail: "release".parse().unwrap(),
            id: "k3f7q2ab".parse().unwrap(),
            writer: user("dev-a"),
            text: "Run the migrations before the smoke tests.".to_owned(),
            tip_key: Some("review".to_owned()),
            run: run(),
            script: script_sha256("agent('dev-a', 'build it')"),
            written_at: at(3),
            retired: Some(TipRetired { by: Some(user("alice")), at: at(9) }),
        },
    );
    snap("tip_retired", &TipRetired { by: Some(user("alice")), at: at(9) });
    snap(
        "tip_vote",
        &TipVote {
            voter: user("dev-b"),
            verdict: TipVerdict::Stale,
            reason: Some("the smoke tests now run the migrations".to_owned()),
            text: script_sha256("Run the migrations before the smoke tests."),
            script: Some(script_sha256("agent('dev-a', 'build it')")),
            at: at(5),
        },
    );
}

#[test]
fn board_question_page() {
    let question = Question::new("Ship?", &["yes".into(), "no".into()], true).unwrap();
    snap(
        "board_question_page",
        &api::Page {
            items: vec![OpenQuestion {
                id: id(7),
                seq: 42,
                at: at(3),
                thread: thread(),
                from: user("dev-a"),
                to: user("alice"),
                questions: question.into(),
            }],
            next_cursor: Some("next".into()),
        },
    );
}

#[test]
fn trail_ratings() {
    snap(
        "trail_rating",
        &TrailRating {
            trail: "release".parse().unwrap(),
            conductor: user("dev-a"),
            run: run(),
            outcome: RatingOutcome::Partly,
            task: "release 2.1 with the migration".to_owned(),
            why: "built and tagged, but the smoke tests needed a rerun".to_owned(),
            script: script_sha256("agent('dev-a', 'build it')"),
            untrusted: false,
            at: at(6),
        },
    );
}

#[test]
fn trail_map() {
    let place = |trail: &str, at: Option<&str>| Place { trail: trail.parse().unwrap(), at: at.map(str::to_owned) };
    let edge = MapEdge {
        from: Some(place("triage", Some("classify"))),
        outcome: Some("bug".to_owned()),
        to: place("fix", None),
    };
    snap(
        "trail_map_move",
        &MapMove {
            conductor: user("dev-a"),
            run: run(),
            leg: 1,
            edge: edge.clone(),
            kind: MoveKind::Fork,
            by: Mover::Ant { ant: user("dev-a") },
            reason: Some("a crash in the parser: a bug to fix".to_owned()),
            at: at(7),
            untrusted: false,
            goal: Some("fix the date parser".to_owned()),
        },
    );
    snap(
        "trail_map_credit",
        &MapCredit {
            conductor: user("dev-a"),
            run: run(),
            outcome: RatingOutcome::Worked,
            source: CreditSource::Task,
            by: user("dev-a"),
            task: Some("Parse dates".to_owned()),
            why: Some("task sq-12 closed as done".to_owned()),
            at: at(8),
        },
    );
    snap(
        "trail_map_mark",
        &MapMark { edge, mark: EdgeMark::Pinned, by: user("alice"), why: Some("bugs go to fix".to_owned()), at: at(9) },
    );
    let why = Some("merged into fix".to_owned());
    snap(
        "trail_map_retired",
        &PlaceRetired { place: place("triage", Some("classify")), by: user("alice"), why, at: at(9) },
    );
    snap(
        "trail_map_proposals",
        &MapProposals {
            ant: user("nav"),
            dream: 4,
            at: at(10),
            proposals: vec![
                MapProposal {
                    finding: "4.1".to_owned(),
                    kind: ProposalKind::Pave,
                    places: vec![place("triage", Some("fix"))],
                    summary: "script freehand place triage@fix: 6 runs entered it, 6 credited".to_owned(),
                    state: ProposalState::Open,
                    reason: None,
                    since: at(10),
                    humans: false,
                },
                MapProposal {
                    finding: "3.2".to_owned(),
                    kind: ProposalKind::UnusedPlaces,
                    places: vec![place("release", Some("announce"))],
                    summary: "prune trail release: no run entered release@announce within 40 days".to_owned(),
                    state: ProposalState::Proposed,
                    reason: Some("drop the announce waypoint: the release trail posts it already".to_owned()),
                    since: at(9),
                    humans: true,
                },
            ],
        },
    );
}

#[test]
fn trail_control() {
    let request = |action| TrailRequest { id: id(1), ant: user("planner"), by: user("alice"), sent_at: at(0), action };
    snap(
        "trail_requests",
        &[
            request(TrailAction::Start {
                trail: TrailSource::Saved("release".parse().unwrap()),
                args: serde_json::json!({"version": "1.2.0"}),
                thread: thread(),
                limits: TrailLimits { steps: 20, ..TrailLimits::DEFAULT },
            }),
            request(TrailAction::Start {
                trail: TrailSource::Script("agent('dev-a', 'build it')".to_owned()),
                args: serde_json::Value::Null,
                thread: thread(),
                limits: TrailLimits::DEFAULT,
            }),
            request(TrailAction::Start {
                trail: TrailSource::Goal("triage the issues opened today".to_owned()),
                args: serde_json::json!({"repo": "app"}),
                thread: thread(),
                limits: TrailLimits { explore: 0, autopilot: false, ..TrailLimits::DEFAULT },
            }),
            request(TrailAction::Stop { run: run() }),
            request(TrailAction::Resume {
                run: run(),
                limits: Some(TrailLimits { steps: 40, ..TrailLimits::DEFAULT }),
            }),
        ],
    );
    let goal = TrailStart {
        trail: None,
        goal: Some("triage the issues opened today".to_owned()),
        args: serde_json::Value::Null,
        limits: TrailLimits::DEFAULT,
    };
    snap("trail_start_goal", &goal);
    let reply = |outcome| TrailReply { request_id: id(1), ant: user("planner"), outcome };
    snap(
        "trail_replies",
        &[
            reply(TrailOutcome::Started { run: run() }),
            reply(TrailOutcome::Stopped {
                run: run(),
                waiting: vec![WaitingStep {
                    to: user("dev-a"),
                    message: id(5),
                    thread: other_thread(),
                    running: Some(false),
                }],
            }),
            reply(TrailOutcome::Resumed { run: run() }),
            reply(TrailOutcome::Stopping { run: run() }),
            reply(TrailOutcome::Refused { error: "no saved trail release".to_owned() }),
        ],
    );
}

/// A run stopped and then past its wall time ends failed on its wall time, its end naming who stopped it.
#[test]
fn a_run_stopped_then_past_its_wall_time_ends_naming_who_stopped_it() {
    let state = RunState::Failed {
        error: "past its wall time limit of 2 seconds while stopped by alice".to_owned(),
        limit: Some(RunLimit::Wall),
        stopped: Some(user("alice")),
    };
    let run = TrailRun { state, stopped_at: Some(at(7)), ..routed_run() };
    let Some(StatusUpdate::RunEnded { state, limit, by, .. }) = StatusUpdate::run_ended(&run) else {
        panic!("a failed run ends");
    };
    assert_eq!((state, limit, by), (RunEnd::Failed, Some(RunLimit::Wall), Some(user("alice"))));
    let run = TrailRun { state: RunState::Stopped { by: user("alice") }, ..run };
    let Some(StatusUpdate::RunEnded { by, .. }) = StatusUpdate::run_ended(&run) else { panic!("a stopped run ends") };
    assert_eq!(by, Some(user("alice")));
}

#[test]
fn trail_run_limits() {
    use ants_proto::RunLimit;
    let limits =
        [RunLimit::Steps, RunLimit::Turns, RunLimit::Wall, RunLimit::Compute, RunLimit::Session, RunLimit::Memory];
    let failed = limits.map(|limit| RunState::Failed {
        error: format!("past its {limit} limit"),
        limit: Some(limit),
        stopped: None,
    });
    snap("trail_run_failed_on_limits", &failed.to_vec());
}

#[test]
fn trail_run_spending_from_a_step() {
    let spends_from = SpendsFrom {
        conductor: user("lead"),
        run: "019a7d2e-0000-7000-8000-000000000009".parse().unwrap(),
        call: 4,
        bounds: StepBounds { steps: 6, turns: 40, until: at(9), route: vec!["deploy".parse().unwrap()] },
    };
    let grant = StepGrant {
        call: 2,
        thread: "019a7d2e-0000-7000-8000-00000000000a".parse().unwrap(),
        steps: 3,
        turns: 20,
        spent: TrailSpent { steps: 1, turns: 2, running: 1 },
    };
    let run = TrailRun { spends_from: Some(spends_from), grants: vec![grant], ..routed_run() };
    snap("trail_run_spending_from_a_step", &run);
}

#[test]
fn trail_answering() {
    let answering = TrailAnswering {
        conductor: user("lead"),
        run: "019a7d2e-0000-7000-8000-000000000009".parse().unwrap(),
        call: 4,
        runs: vec!["019a7d2e-0000-7000-8000-00000000000b".parse().unwrap()],
    };
    snap("trail_answering", &answering);
}
