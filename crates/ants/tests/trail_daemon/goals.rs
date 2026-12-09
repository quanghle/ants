//! Goal starts, autopilot and exploration: a run started for a goal, by run_trail, a human's request as `ants trail
//! run --goal` sends it, or a schedule's firing, has no place until its navigator chooses its first, woken with the
//! places to start at for the goal, across a restart too; that move is the run's start by the navigator, on the map
//! with the goal. At a fork, while the run's autopilot is on, a pinned edge or one with a strong record is taken with
//! no navigator's turn, the move recorded as by autopilot with why, and a weak one is left to the navigator. A
//! navigator's moves to places no credited edge leads to spend the run's explore budget, past which they are refused.

use ants_proto::{
    CreditSource, EdgeMark, LegVia, MapCredit, MapEdge, MapMark, MapMove, MapRecord, MoveKind, Mover, Navigate,
    NavigateAction, NavigationKind, Place, RatingOutcome, TRAIL_MAP_BUCKET, trail_map_move_key,
};

use super::children::human_origin;
use super::forks::{FIX, TRIAGE, answer_now, navigate, start_triage};
use super::*;

const GOAL: &str = "triage and classify the bug ants-1";

/// Saves [`TRIAGE`] and [`FIX`] for the colony.
async fn save_triage(server: &NatsServer) {
    save_for_colony(server, "triage", TRIAGE).await;
    save_for_colony(server, "fix", FIX).await;
}

fn place(text: &str) -> Place {
    text.parse().unwrap()
}

/// A start of a run for [`GOAL`] by the human on `thread`, under `limits`.
fn goal_start(thread: ThreadId, limits: TrailLimits) -> StartRun {
    StartRun {
        trail: TrailSource::Goal(GOAL.to_owned()),
        args: json!("ants-1"),
        owner: Some(ants_test_support::human()),
        origin: human_origin(),
        thread,
        limits,
        spends_from: None,
        work_branch: None,
    }
}

/// Go to `trail` at `at` for `run`, by its navigator lead, for `reason`.
fn go(run: &RunId, trail: &str, at: Option<&str>, reason: &str) -> Navigate {
    Navigate {
        trail: Some(trail.parse().unwrap()),
        at: at.map(str::to_owned),
        ..navigate(run, NavigateAction::Go, reason)
    }
}

/// Record on the map `runs` runs of lead's taking `edge`, each credited by lead's own rating as `outcome`.
async fn took(lead: &Conductor, edge: &MapEdge, runs: usize, outcome: RatingOutcome) {
    let now = chrono::Utc::now();
    for _ in 0..runs {
        let run = RunId::generate();
        let taken = MapMove {
            conductor: ant("lead"),
            run: run.clone(),
            leg: 1,
            edge: edge.clone(),
            kind: MoveKind::Fork,
            by: Mover::Ant { ant: ant("lead") },
            reason: Some("it worked before".to_owned()),
            at: now,
            untrusted: false,
            goal: None,
        };
        lead.trails.map().put_move(&taken).await.unwrap();
        let credit = MapCredit {
            conductor: ant("lead"),
            run,
            outcome,
            source: CreditSource::Own,
            by: ant("lead"),
            task: None,
            why: None,
            at: now,
        };
        assert!(lead.trails.map().put_credit(&credit).await.unwrap());
    }
}

/// Pin `edge` on the map, as a human does.
async fn pin(server: &NatsServer, edge: &MapEdge) {
    let (_, js) = ants_daemon::bus::connect(&server.url, None, None, &ants_test_support::human(), "pin").await.unwrap();
    let mark = MapMark {
        edge: edge.clone(),
        mark: EdgeMark::Pinned,
        by: ants_test_support::human(),
        why: None,
        at: chrono::Utc::now(),
    };
    let map = DirectKv::whole(&js, None, TRAIL_MAP_BUCKET).await.unwrap();
    map.put(&mark.key(), serde_json::to_vec(&mark).unwrap()).await.unwrap();
}

#[tokio::test]
async fn run_trail_starts_a_run_for_a_goal_whose_navigator_chooses_its_first_place() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_triage(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let dir = scratch_dir("trail-goal-mcp");
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let asked = Envelope::new(ants_test_support::human(), ant("lead"), "triage ants-1")
        .with_owner(Some(ants_test_support::human()));
    let turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let (ok, text) = run_trail(&client, json!({"goal": GOAL, "name": "triage"})).await;
    assert!(!ok && text.contains("exactly one of `name`, `script` and `goal`"), "{text}");
    let (ok, text) = run_trail(&client, json!({"goal": "two\nlines"})).await;
    assert!(!ok && text.contains("goal: the goal is one line"), "{text}");
    let (ok, text) = run_trail(&client, json!({"goal": GOAL, "args": "ants-1"})).await;
    assert!(ok && text.contains("It has no place yet: its navigator is woken on the thread"), "{text}");
    let run = started(&text);
    drop(turn);

    let woken = lead.wake().await;
    let wake = woken.navigates.as_deref().unwrap();
    assert_eq!((&wake.run, wake.kind, &wake.place), (&run, NavigationKind::Start, &None));
    assert_eq!((&woken.to, &woken.thread_id), (&ant("lead"), &asked.thread_id));
    let text = &woken.text;
    let waits = format!("[ants] Run {run} waits on its navigator, lead, to choose where it starts, for its goal.");
    assert!(text.starts_with(&waits), "{text}");
    assert!(text.contains(&format!("- Started for the goal \"{GOAL}\"")) && text.contains("- Route: no place yet."));
    assert!(text.contains("State: ants-1") && text.contains(&format!("The run's goal: {GOAL}")), "{text}");
    assert!(text.contains(&format!("Places to start a run for \"{GOAL}\" at")), "{text}");
    assert!(text.contains("triage@classify") && text.contains("worth exploring: no run took it yet"), "{text}");
    assert!(text.contains("No edge from here has a good record") && text.contains("Explore budget: 2 of 2"), "{text}");
    assert!(text.contains("\"go\" enters the run's first place"), "{text}");
    // The navigator is woken before the header records it so.
    eventually("the header records the navigator woken", async || {
        lead.header(&run).await.navigation.is_some_and(|navigation| navigation.woken)
    })
    .await;
    let header = lead.header(&run).await;
    assert!(header.route.is_empty(), "no place yet");
    assert_eq!((header.goal.as_deref(), header.explored), (Some(GOAL), 0));
    let navigation = header.navigation.unwrap();
    assert_eq!((navigation.kind, &navigation.navigator), (NavigationKind::Start, &ant("lead")));
    let notes = lead.notes(&asked.thread_id, 1).await;
    assert!(notes[0].contains(&format!("for the goal \"{GOAL}\" started, at no place yet: lead chooses")), "{notes:?}");

    for action in [NavigateAction::Detour, NavigateAction::Take] {
        let asked = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, action, "fix first") };
        let asked = if action == NavigateAction::Take { navigate(&run, action, "why not") } else { asked };
        let refused = answer_now(&lead.trails, &ant("lead"), asked).await.unwrap_err();
        assert!(refused.contains("waits on its navigator for its first place: go there, or finish"), "{refused}");
    }
    let nowhere = Navigate { at: Some("classify".to_owned()), ..navigate(&run, NavigateAction::Go, "classify it") };
    let refused = answer_now(&lead.trails, &ant("lead"), nowhere).await.unwrap_err();
    assert!(refused.contains("a run's first place is a saved trail"), "{refused}");

    let handling = mcp.begin(&woken);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let args = json!({"action": "go", "trail": "triage", "at": "classify", "reason": "triage sorts an issue first"});
    let (ok, text) = call(&client, "navigate", args).await;
    let explored = "No credited edge leads there: an exploration, 1 of its explore budget of 2 left.";
    assert_eq!((ok, text), (true, format!("Run {run} goes on to triage@classify. {explored}")));
    drop(handling);
    let step = lead.step().await;
    assert_eq!(step.text, "what is ants-1?", "the run's input is its first place's");
    let header = lead.header(&run).await;
    let start = LegVia {
        kind: MoveKind::Start,
        by: Mover::Ant { ant: ant("lead") },
        reason: Some("triage sorts an issue first".to_owned()),
        outcome: None,
    };
    assert_eq!((header.route.len(), &header.route[0].via, header.explored), (1, &start, 1));
    assert!(header.navigation.is_none());
    let map = DirectKv::whole(&lead.js, None, TRAIL_MAP_BUCKET).await.unwrap();
    let key = trail_map_move_key(&ant("lead"), &run, 0);
    let Some(MapRecord::Move(taken)) = MapRecord::read(&key, &map.get(&key).await.unwrap().unwrap()) else {
        panic!("no move {key}")
    };
    assert_eq!((taken.edge.to_string(), taken.goal.as_deref()), ("start -> triage@classify".to_owned(), Some(GOAL)));
    assert_eq!((taken.kind, taken.reason.as_deref()), (MoveKind::Start, Some("triage sorts an issue first")));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_human_s_request_starts_a_run_for_a_goal_that_waits_on_its_navigator_across_a_restart() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_triage(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mut answers = lead.client.subscribe(subject::trailed(&ant("lead"))).await.unwrap();
    let thread = ThreadId::generate();
    let limits = TrailLimits { explore: 1, ..TrailLimits::DEFAULT };
    let action = TrailAction::Start {
        trail: TrailSource::Goal(GOAL.to_owned()),
        args: json!("ants-1"),
        thread: thread.clone(),
        limits,
    };
    let request = TrailRequest::new(ant("lead"), ants_test_support::human(), action);
    let run: RunId = request.id.to_string().parse().unwrap();
    let started = loop {
        lead.client.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap();
        if let Some(outcome) = answers_to(&mut answers, request.id, Duration::from_millis(300)).await {
            break outcome;
        }
    };
    assert_eq!(started, TrailOutcome::Started { run: run.clone() });
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().kind, NavigationKind::Start);
    assert!(woken.text.contains("Explore budget: 1 of 1"), "{}", woken.text);
    let header = lead.header(&run).await;
    assert_eq!((header.owner.as_ref(), header.limits), (Some(&ants_test_support::human()), limits));
    eventually("the wake is stored sent", async || {
        lead.header(&run).await.navigation.is_some_and(|navigation| navigation.woken)
    })
    .await;
    drop(lead);

    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(lead.wakes_no_one(Duration::from_millis(500)).await, "a navigator woken is not woken again");
    let first = go(&run, "triage", Some("classify"), "triage sorts an issue first");
    answer_now(&lead.trails, &ant("lead"), first).await.unwrap();
    let step = lead.step().await;
    assert_eq!(step.text, "what is ants-1?", "the restarted run held its input");
    assert!(lead.reply(&step, "bug").await);
    lead.wake().await;
    let refused = answer_now(&lead.trails, &ant("lead"), go(&run, "fix", None, "a bug to fix")).await.unwrap_err();
    assert!(refused.contains("spent its explore budget, 1 moves to places no credited edge"), "{refused}");
    assert!(refused.contains("and fix is one: go where a credited edge leads"), "{refused}");
    let finish = navigate(&run, NavigateAction::Finish, "no budget left to explore");
    answer_now(&lead.trails, &ant("lead"), finish).await.unwrap();
    assert_eq!(lead.result(&run).await, Value::Null);
    assert_eq!(lead.header(&run).await.route_text(), "triage@classify");
}

#[tokio::test]
async fn a_schedule_s_firing_starts_a_run_for_its_goal_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_triage(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let start = TrailStart {
        trail: None,
        goal: Some(GOAL.to_owned()),
        args: json!("ants-1"),
        limits: TrailLimits { steps: 9, ..TrailLimits::DEFAULT },
    };
    let firing = Envelope::new(ant("nightly"), ant("lead"), "Scheduled run of the goal.")
        .with_owner(Some(ants_test_support::human()))
        .from_webhook()
        .starting(Some(start.clone()));
    let run = lead.trails.start_fired(&firing, &start).await.unwrap();
    assert_eq!(run.as_str(), firing.id.to_string(), "the run takes the firing's id");
    let woken = lead.wake().await;
    assert_eq!(
        (woken.navigates.as_deref().unwrap().kind, &woken.thread_id),
        (NavigationKind::Start, &firing.thread_id)
    );
    let header = lead.header(&run).await;
    assert!(!header.origin.trusted() && header.goal.as_deref() == Some(GOAL), "{header:?}");
    assert_eq!(lead.trails.start_fired(&firing, &start).await.unwrap(), run, "delivered again");
    assert_eq!(lead.header(&run).await.started_at, header.started_at, "no run starts again");
    answer_now(&lead.trails, &ant("lead"), go(&run, "triage", Some("classify"), "triage first")).await.unwrap();
    assert_eq!(lead.step().await.text, "what is ants-1?");

    let both = TrailStart { trail: Some("triage".parse().unwrap()), ..start };
    let firing =
        Envelope::new(ant("nightly"), ant("lead"), "Scheduled run.").from_webhook().starting(Some(both.clone()));
    let refused = lead.trails.start_fired(&firing, &both).await.unwrap_err();
    assert!(refused.contains("exactly one of a saved trail and a goal"), "{refused}");
}

#[tokio::test]
async fn autopilot_follows_a_pinned_or_strong_edge_and_leaves_a_weak_one_to_the_navigator() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_triage(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let edge = |outcome: &str| MapEdge {
        from: Some(place("triage@classify")),
        outcome: Some(outcome.to_owned()),
        to: place("fix"),
    };
    pin(&server, &edge("bug")).await;
    let (run, thread) = start_triage(&mut lead, "bug").await;
    let step = lead.step().await;
    assert_eq!(step.text, "fix ants-1", "autopilot took the pinned edge with the fork's state");
    assert!(lead.wakes_no_one(Duration::from_millis(200)).await, "no navigator's turn");
    let header = lead.header(&run).await;
    let pinned = LegVia {
        kind: MoveKind::Fork,
        by: Mover::Autopilot,
        reason: Some("pinned".to_owned()),
        outcome: Some("bug".to_owned()),
    };
    assert_eq!((&header.route[1].via, header.route[0].outcome.as_deref()), (&pinned, Some("bug")));
    assert_eq!(header.explored, 0, "autopilot spends no exploration");
    let notes = lead.notes(&thread, 4).await;
    let told = "forked at triage@classify with outcome bug: autopilot takes triage@classify -[bug]-> fix (pinned).";
    assert!(notes.iter().any(|note| note.contains(told)), "{notes:?}");
    assert!(lead.reply(&step, "patched").await);
    assert_eq!(lead.result(&run).await, json!("patched"));

    took(&lead, &edge("question"), 4, RatingOutcome::Worked).await;
    let (weak, _) = start_triage(&mut lead, "question").await;
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().run, weak, "4 credited runs leave the fork to the navigator");
    assert!(woken.text.contains("Explore budget: 2 of 2"), "a good record asks no exploring: {}", woken.text);
    assert!(!woken.text.contains("No edge from here has a good record"), "{}", woken.text);
    let followed = answer_now(&lead.trails, &ant("lead"), go(&weak, "fix", None, "fixes questions too")).await.unwrap();
    assert_eq!(followed, format!("Run {weak} goes on to fix."), "a credited edge is no exploration");
    assert_eq!(lead.step().await.text, "fix ants-1");
    assert_eq!(lead.header(&weak).await.explored, 0);

    took(&lead, &edge("question"), 1, RatingOutcome::Worked).await;
    let (strong, _) = start_triage(&mut lead, "question").await;
    assert_eq!(lead.step().await.text, "fix ants-1");
    let via = &lead.header(&strong).await.route[1].via;
    assert_eq!((&via.by, via.reason.as_deref()), (&Mover::Autopilot, Some("5 credited runs, 100% worked")));

    let off = TrailLimits { autopilot: false, ..TrailLimits::DEFAULT };
    let thread = ThreadId::generate();
    let run = lead.trails.start(StartRun { limits: off, ..goal_start(thread, off) }).await.unwrap();
    lead.wake().await;
    answer_now(&lead.trails, &ant("lead"), go(&run, "triage", Some("classify"), "triage first")).await.unwrap();
    let step = lead.step().await;
    assert!(lead.reply(&step, "bug").await);
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().kind, NavigationKind::Fork, "autopilot off takes no pinned edge");
}
