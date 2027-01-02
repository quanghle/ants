//! Rating trail runs and finding saved trails: a run's end invites its conductor to rate it unless a waited
//! `run_trail` answer told it, `rate_trail` rates the saved trails a run took or was saved as, and `find_trails` ranks
//! the saved trails for a task by their ratings.

use ants_proto::{
    AntIdentity, Assignee, Board, HumanEntry, RatingOutcome, Requester, TRAIL_RATINGS_BUCKET, TRAIL_TIPS_BUCKET,
    TRAILS_BUCKET, TaskChange, TaskDraft, TaskId, TaskOp, TaskOutcome, TaskRequest, Team, TeamDirectory, TrailRating,
    TrailRunIndex, WEBHOOK_ALLOW, script_sha256, trail_rating_key, trail_runs_index_key,
};

use super::*;

type Client = RunningService<RoleClient, ClientConfig>;

/// A script described as `description`, answering its args plus one.
fn described(description: &str) -> String {
    format!("meta = {{\"name\": \"t\", \"description\": \"{description}\", \"phases\": [\"one\"]}}\nargs[\"n\"] + 1\n")
}

/// The id of the run `run_trail` says ended, with `wait`.
fn ended_run(text: &str) -> RunId {
    text.strip_prefix("Run ").unwrap().split_once(' ').unwrap().0.parse().unwrap()
}

/// An MCP client of `mcp` on the thread `message` starts, handling it.
async fn handling(mcp: &Mcp, message: &Envelope) -> (Client, ants_daemon::mcp::Turn) {
    let turn = mcp.begin(message);
    (mcp_client(mcp, &message.thread_id).await, turn)
}

async fn rate(client: &Client, run: &RunId, outcome: &str, task: &str, why: &str) -> (bool, String) {
    call(client, "rate_trail", json!({"run": run.as_str(), "outcome": outcome, "task": task, "why": why})).await
}

fn assert_turn_guidance(text: &str) {
    assert!(text.contains("After rating, end the turn with complete: nothing needs a reply."), "{text}");
    assert!(!text.contains("task_done"), "{text}");
}

/// The ids of the runs whose end lists `index`, `lead`'s.
async fn listed(js: &async_nats::jetstream::Context) -> Vec<RunId> {
    let kv = DirectKv::new(js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let index = kv.get(trail_runs_index_key(&ant("lead"))).await.unwrap();
    index.map_or_default(|index| serde_json::from_slice::<TrailRunIndex>(&index).unwrap().runs)
}

impl Conductor {
    /// The next invitation to rate `run`, passing over those of other runs.
    async fn invitation_of(&mut self, run: &RunId) -> Envelope {
        loop {
            let invited = self.invitation().await;
            if invited.text.starts_with(&format!("[ants] Run {run} ")) {
                return invited;
            }
        }
    }

    /// Whether, once its runs are settled, no invitation to rate `run` came.
    async fn invites_not(&mut self, run: &RunId) -> bool {
        assert!(self.sends_no_step().await);
        !self.invited.iter().any(|invited| invited.text.starts_with(&format!("[ants] Run {run} ")))
    }
}

async fn rating_tasks(lead: &Conductor) -> (ants_daemon::tasks::Stores, ants_daemon::tasks::keeper::Asker) {
    for config in [hub::tasks_config(), hub::boards_config(), hub::task_queue_config(), hub::teams_config()] {
        lead.js.create_stream(config).await.unwrap();
    }
    hub::ensure_bucket(&lead.js, hub::Object::Humans).await.unwrap();
    hub::ensure_bucket(&lead.js, hub::Object::Identities).await.unwrap();
    let stores = ants_daemon::tasks::Stores::open(&lead.js, None).await.unwrap();
    let human = ants_test_support::human();
    let entry = HumanEntry::new(human.clone());
    stores.humans.put(entry.key(), serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let lead_ant = ant("lead");
    let identity = AntIdentity::new(lead_ant.clone(), "lead-id".to_owned(), chrono::Utc::now());
    stores.identities.put(lead_ant.as_str(), serde_json::to_vec(&identity).unwrap()).await.unwrap();
    let mut teams = TeamDirectory::default();
    teams.create(Team::new(ant("team"), lead_ant, human.clone()), None).unwrap();
    ants_daemon::teams::write(&stores.teams, &teams, 0).await.unwrap();
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: ant("team"),
        owner: human.clone(),
        created_by: human,
        created_at: chrono::Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let asker = ants_daemon::tasks::keeper::Asker::local(lead.client.clone(), &lead.js, None).await.unwrap();
    (stores, asker)
}

async fn rating_task(asker: &ants_daemon::tasks::keeper::Asker, thread: &ThreadId) -> TaskId {
    let draft = TaskDraft { assignee: Some(Assignee::Ant { ant: ant("lead") }), ..TaskDraft::new("Rate a trail", 2) };
    let create = TaskRequest::new(
        &Requester::Human(ants_test_support::human()),
        TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
    );
    let Some(TaskOutcome::Applied { task, .. }) = asker.ask(&create).await.unwrap() else { panic!("not created") };
    let change = TaskChange::AttemptStarted {
        ant: ant("lead"),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let start = TaskRequest::new(&Requester::Ant(ant("lead")), TaskOp::Change { task: task.clone(), change });
    assert!(matches!(asker.ask(&start).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    task
}

#[tokio::test]
async fn rating_invitations_and_waited_answers_declare_live_tasks_and_ordinary_threads_need_no_reply() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-rating-task");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let (stores, asker) = rating_tasks(&lead).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    mcp.with_tasks(ants_daemon::mcp::TaskAccess::local(stores, lead.client.clone(), lead.js.clone(), None));
    let human = ants_test_support::human();
    let current = Envelope::new(human.clone(), ant("lead"), "rate").with_owner(Some(human.clone()));
    let ordinary = Envelope::new(human.clone(), ant("lead"), "ordinary").with_owner(Some(human));
    let task = rating_task(&asker, &current.thread_id).await;

    let run = lead.start_on("1\n", TrailLimits::default(), current.thread_id.clone()).await;
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!(1) });
    let invited = lead.invitation_of(&run).await;
    assert!(
        invited.text.contains("After rating, declare where the task stands: task_done, task_wait or task_release."),
        "{}",
        invited.text
    );
    assert!(invited.text.contains("complete is not a task declaration"), "{}", invited.text);
    assert!(!invited.text.contains("nothing needs a reply"), "{}", invited.text);

    let kv = lead.js.get_key_value(TRAIL_RUNS_BUCKET).await.unwrap();
    let index = TrailRunIndex { runs: vec![run.clone()] };
    kv.put(trail_runs_index_key(&ant("lead")), serde_json::to_vec(&index).unwrap().into()).await.unwrap();
    drop(lead);
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let resent = lead.invitation_of(&run).await;
    assert_eq!(resent.id, invited.id);
    assert!(
        resent.text.contains("After rating, declare where the task stands: task_done, task_wait or task_release."),
        "{}",
        resent.text
    );
    assert!(!resent.text.contains("nothing needs a reply"), "{}", resent.text);
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    mcp.with_tasks(ants_daemon::mcp::TaskAccess::local(
        ants_daemon::tasks::Stores::open(&lead.js, None).await.unwrap(),
        lead.client.clone(),
        lead.js.clone(),
        None,
    ));
    let (client, _turn) = handling(&mcp, &current).await;
    let (other, _other_turn) = handling(&mcp, &ordinary).await;
    let (ok, status) = call(&client, "trail_status", json!({"run": run.as_str()})).await;
    assert!(ok && status.contains("rate_trail(run: ") && !status.contains("After rating"), "{status}");

    let (ok, text) = run_trail(&client, json!({"script": format!("{META}1\n"), "wait": true})).await;
    assert!(ok && text.contains("is done."), "{text}");
    assert!(
        text.contains("After rating, declare where the task stands: task_done, task_wait or task_release."),
        "{text}"
    );
    assert!(text.contains("complete is not a task declaration"), "{text}");
    let waited = ended_run(&text);
    assert!(lead.invites_not(&waited).await, "the waited answer supplies the invitation");

    let (ok, text) =
        run_trail(&client, json!({"script": format!("{META}raise ValueError('bad')\n"), "wait": true})).await;
    assert!(ok && text.contains("failed.") && text.contains("find_trails"), "{text}");
    assert!(
        text.contains("After rating, declare where the task stands: task_done, task_wait or task_release."),
        "{text}"
    );
    let waited = ended_run(&text);
    assert!(lead.invites_not(&waited).await);

    let (ok, text) = run_trail(&other, json!({"script": format!("{META}1\n"), "wait": true})).await;
    assert!(ok && text.contains("After rating, end the turn with complete: nothing needs a reply."), "{text}");
    assert!(!text.contains("task_done"), "{text}");
    let waited = ended_run(&text);
    assert!(lead.invites_not(&waited).await);
    let (ok, text) =
        run_trail(&other, json!({"script": format!("{META}raise ValueError('bad')\n"), "wait": true})).await;
    assert!(ok && text.contains("After rating, end the turn with complete: nothing needs a reply."), "{text}");
    assert!(text.contains("find_trails") && !text.contains("task_done"), "{text}");

    let (ok, text) = call(&client, "task_done", json!({"reason": "done", "resolution": "failed"})).await;
    assert!(ok && text.contains(&format!("Task {task} is closed as failed")), "{text}");
    let run = lead.start_on("raise ValueError('bad')\n", TrailLimits::default(), current.thread_id.clone()).await;
    assert!(matches!(lead.ended(&run).await, RunState::Failed { .. }));
    let invited = lead.invitation_of(&run).await;
    assert!(
        invited.text.contains("After rating, end the turn with complete: nothing needs a reply."),
        "{}",
        invited.text
    );
    assert!(invited.text.contains("find_trails"), "{}", invited.text);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn an_unreadable_task_queue_does_not_hold_back_rating_invitations_or_their_restart_resend() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let (stores, _) = rating_tasks(&lead).await;
    lead.trails.with_tasks(stores.clone());
    let bad = "sq-bad".parse().unwrap();
    let key = ants_proto::task_due_key(&ant("lead"), &bad);
    stores.queue.put(&key, b"not a task queue entry".to_vec()).await.unwrap();
    assert!(stores.due_checked(&ant("lead")).await.is_err());

    for script in ["'the-result'\n", "raise ValueError('the-error')\n"] {
        let run = lead.start(script, TrailLimits::default()).await;
        let ended = lead.ended(&run).await;
        let invited = lead.invitation_of(&run).await;
        assert!(invited.text.contains("rate_trail(run:"), "{}", invited.text);
        assert!(invited.text.contains("After rating, declare where the task stands (task_done, task_wait or task_release) if this thread holds one; otherwise end the turn with complete."), "{}", invited.text);
        assert!(!invited.text.contains("nothing needs a reply"), "{}", invited.text);
        match ended {
            RunState::Done { .. } => assert!(invited.text.contains("the-result"), "{}", invited.text),
            RunState::Failed { .. } => {
                assert!(invited.text.contains("the-error") && invited.text.contains("find_trails"), "{}", invited.text);
            }
            state => panic!("not ended: {state:?}"),
        }
        lead.trails.settled().await;
        assert!(!listed(&lead.js).await.contains(&run), "a sent invitation does not hold the index");

        if script.starts_with('\'') {
            let kv = lead.js.get_key_value(TRAIL_RUNS_BUCKET).await.unwrap();
            let index = TrailRunIndex { runs: vec![run.clone()] };
            kv.put(trail_runs_index_key(&ant("lead")), serde_json::to_vec(&index).unwrap().into()).await.unwrap();
            drop(lead);
            lead = conductor(&server, &ants_binary(), Vec::new()).await;
            let resent = lead.invitation_of(&run).await;
            assert_eq!(resent.id, invited.id);
            assert!(
                resent.text.contains("if this thread holds one; otherwise end the turn with complete."),
                "{}",
                resent.text
            );
            lead.trails.settled().await;
            assert!(!listed(&lead.js).await.contains(&run));
        }
    }
}

#[tokio::test]
async fn a_run_s_end_invites_its_conductor_to_rate_it_once_unless_a_waited_answer_did_or_it_was_stopped() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-invite");
    let saved = dir.join("saved");
    std::fs::create_dir_all(&saved).unwrap();
    std::fs::write(saved.join("deploy.py"), described("Deploy the web app")).unwrap();
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(saved.clone())).await;
    let human = ants_test_support::human();
    let start = StartRun {
        trail: TrailSource::Saved("deploy".parse().unwrap()),
        args: json!({"n": 1}),
        owner: Some(human.clone()),
        origin: Origin { by: Starter::Human { user: human.clone() }, channel: None },
        untrusted_task: false,
        thread: ThreadId::generate(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let run = lead.trails.start(start.clone()).await.unwrap();
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!(2) });
    let invited = lead.invitation_of(&run).await;
    assert_eq!((&invited.from, &invited.to), (&ant("lead"), &ant("lead")), "the conductor invites itself");
    assert_eq!((&invited.thread_id, invited.owner.as_ref()), (&start.thread, Some(&human)), "on the run's thread");
    assert_eq!((invited.allow.as_ref(), invited.in_reply_to), (None, None), "a trusted run's, prompted");
    let text = &invited.text;
    assert!(text.starts_with(&format!("[ants] Run {run} of trail deploy ended done (")), "{text}");
    assert!(text.contains("Result:\n2\nArgs: {\"n\":1}\nrate_trail(run: "), "{text}");
    assert_turn_guidance(text);
    assert!(!text.contains("find_trails"), "a run that went well: {text}");
    eventually("the run is unlisted once its end is told", async || !listed(&lead.js).await.contains(&run)).await;

    let failing = lead.start("def f():\n    raise ValueError('bad')\nf()\n", TrailLimits::default()).await;
    assert!(matches!(lead.ended(&failing).await, RunState::Failed { .. }));
    let text = lead.invitation_of(&failing).await.text;
    assert!(text.contains(" of an inline script ended failed (") && text.contains("\nfind_trails(query) "), "{text}");
    assert_turn_guidance(&text);

    let stopped = lead.start("await agent(\"go\", ant=\"dev\")\n", TrailLimits::default()).await;
    lead.step().await;
    lead.trails.stop(&stopped, &ant("lead")).await.unwrap();
    while !lead.told().await.text.contains("was stopped by lead") {}
    assert!(lead.invites_not(&stopped).await, "a stopped run is resumed, not rated");

    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let asked = Envelope::new(human.clone(), ant("lead"), "deploy").with_owner(Some(human.clone()));
    let (client, _turn) = handling(&mcp, &asked).await;
    let (ok, text) = run_trail(&client, json!({"name": "deploy", "args": {"n": 4}, "wait": true})).await;
    assert!(ok && text.contains("is done. Result:\n5\nrate_trail(run: "), "the answer invites the rating: {text}");
    assert_turn_guidance(&text);
    let waited = ended_run(&text);
    assert!(lead.invites_not(&waited).await, "the waited answer told the end");
    eventually("the waited run is unlisted", async || !listed(&lead.js).await.contains(&waited)).await;

    let (ok, text) =
        run_trail(&client, json!({"script": format!("{META}raise ValueError('bad')\n"), "wait": true})).await;
    assert!(ok && text.contains("failed. Error:") && text.contains("\nfind_trails(query) "), "{text}");
    assert_turn_guidance(&text);
    let waited_failure = ended_run(&text);
    assert!(lead.invites_not(&waited_failure).await, "the waited failure told the end");

    let js = lead.js.clone();
    drop(lead);
    let kv = js.get_key_value(TRAIL_RUNS_BUCKET).await.unwrap();
    let index = TrailRunIndex { runs: vec![run.clone()] };
    kv.put(trail_runs_index_key(&ant("lead")), serde_json::to_vec(&index).unwrap().into()).await.unwrap();
    let mut again = conductor_saving(&server, &ants_binary(), Vec::new(), Some(saved)).await;
    let resent = again.invitation_of(&run).await;
    assert_eq!(
        resent.id, invited.id,
        "a daemon that stopped before unlisting the run invites again, as the same message"
    );
    eventually("the run is unlisted", async || !listed(&again.js).await.contains(&run)).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_invitation_to_rate_a_run_started_on_the_thread_of_a_step_to_the_conductor_answers_not_the_step() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start("await agent(\"do it\")\n", TrailLimits::default()).await;
    let step = lead.step().await;
    assert_eq!((&step.from, &step.to), (&ant("lead"), &ant("lead")), "a step to the conductor itself");
    let nested = lead.start_on("1\n", TrailLimits::default(), step.thread_id.clone()).await;
    assert_eq!(lead.ended(&nested).await, RunState::Done { result: json!(1) });
    let invited = lead.invitation_of(&nested).await;
    assert_eq!((&invited.thread_id, invited.rating_of.as_ref()), (&step.thread_id, Some(&nested)));
    assert!(!lead.trails.take(&invited).await.unwrap(), "the invitation is left to prompt the conductor");
    assert!(lead.trails.invites(&invited).await, "and lets its turn rate the run");
    assert!(!lead.header(&run).await.state.finished(), "the step is still waited on");
    assert!(lead.reply(&step, "done").await, "the conductor's reply answers the step");
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("done") });
}

#[tokio::test]
async fn rate_trail_rates_the_saved_trails_a_run_took_and_find_trails_ranks_them_on_matching_tasks() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-ratings");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let human = ants_test_support::human();
    let asked = Envelope::new(human.clone(), ant("lead"), "deploy").with_owner(Some(human.clone()));
    let (client, _turn) = handling(&mcp, &asked).await;
    let web = described("Deploy the web app to staging");
    for (name, script) in [("deploy-web", web.as_str()), ("deploy-db", &described("Migrate the database schema"))] {
        let (ok, text) = call(&client, "save_trail", json!({"name": name, "script": script})).await;
        assert!(ok, "{text}");
    }

    let (ok, text) = run_trail(&client, json!({"name": "deploy-web", "args": {"n": 1}, "wait": true})).await;
    assert!(ok, "{text}");
    let first = ended_run(&text);
    let (ok, text) = rate(&client, &first, "worked", "deploying web apps", "it shipped").await;
    let rated = format!("Rated run {first} worked for trail deploy-web (task: \"deploying web apps\").");
    assert!(ok && text == rated, "{text}");
    let ratings = DirectKv::new(&lead.js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
    let key = trail_rating_key(&"deploy-web".parse().unwrap(), &ant("lead"), &first);
    let stored: TrailRating = serde_json::from_slice(&ratings.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!((stored.outcome, stored.why.as_str()), (RatingOutcome::Worked, "it shipped"));
    assert_eq!(stored.script, script_sha256(&web), "the script the run took");
    let (ok, text) = rate(&client, &first, "partly", "deploying web apps", "the notes needed a hand").await;
    assert!(ok && text.contains(" It replaces the earlier rating (worked)."), "{text}");
    assert!(text.ends_with("\nOther saved trails for this task: find_trails(query: \"deploying web apps\")."));

    for (run, outcome, task, why, refused) in [
        (RunId::generate(), "worked", "a task", "a reason", "lead conducts no run "),
        (first.clone(), "great", "a task", "a reason", "no outcome \"great\": use worked, partly or failed"),
        (first.clone(), "worked", " ", "a reason", "the task is empty"),
        (first.clone(), "worked", "a task", &"x".repeat(501), "the reason has 501 characters"),
    ] {
        let (ok, text) = rate(&client, &run, outcome, task, why).await;
        assert!(!ok && text.contains(refused), "{refused}: {text}");
    }
    let going = lead.start("await agent(\"go\", ant=\"dev\")\n", TrailLimits::default()).await;
    lead.step().await;
    let (ok, text) = rate(&client, &going, "worked", "a task", "a reason").await;
    assert!(!ok && text.contains("has not ended"), "{text}");

    let (ok, text) = run_trail(&client, json!({"name": "deploy-web", "args": {"n": 2}, "wait": true})).await;
    assert!(ok, "{text}");
    let second = ended_run(&text);
    assert!(rate(&client, &second, "worked", "deploy a web app", "smooth").await.0);
    let inline = described("Ship a web app to staging");
    let (ok, text) = run_trail(&client, json!({"script": inline, "args": {"n": 1}})).await;
    let well = "\nSaved trails with good records for such tasks: deploy-web (1 worked, 1 partly, 0 failed); \
                run_trail(name: …) runs one.";
    assert!(ok && text.ends_with(well), "a script described as a well rated trail is: {text}");
    let shipped = started(&text);
    lead.ended(&shipped).await;
    let (ok, text) = rate(&client, &shipped, "worked", "deploying web apps", "fine").await;
    assert!(ok && text.starts_with(&format!("Run {shipped} ran an inline script: ")), "{text}");
    let serves = "\nSaved trail deploy-web already serves such tasks (1 worked, 1 partly, 0 failed): \
                  run_trail(name: \"deploy-web\") next time.";
    assert!(text.ends_with(serves), "{text}");
    let (ok, text) = run_trail(&client, json!({"script": described("CI"), "args": {"n": 1}})).await;
    assert!(ok && text.ends_with("invites this ant's rating of it."), "a description without words names none: {text}");
    let wordless = started(&text);
    lead.ended(&wordless).await;
    let (ok, text) = rate(&client, &wordless, "worked", "CI", "green").await;
    assert!(ok && text.contains(&format!("\nsave_trail(run: \"{wordless}\", name: …) saves its script")), "{text}");
    assert!(!text.contains("already serves"), "a task without words is served by none: {text}");

    let (ok, text) = run_trail(&client, json!({"script": described("Count up"), "args": {"n": 1}, "wait": true})).await;
    assert!(ok, "{text}");
    let counted = ended_run(&text);
    let (ok, text) = rate(&client, &counted, "worked", "counting up by one", "right").await;
    assert!(ok && text.contains(&format!("\nsave_trail(run: \"{counted}\", name: …) saves its script")), "{text}");
    let (ok, text) = call(&client, "save_trail", json!({"name": "count-up", "run": counted.as_str()})).await;
    assert!(ok, "{text}");
    let (ok, text) = rate(&client, &counted, "worked", "counting up by one", "right").await;
    let rated = format!("Rated run {counted} worked for trail count-up (saved from its script) (task: ");
    assert!(ok && text.starts_with(&rated) && !text.contains("save_trail"), "{text}");

    let (ok, text) = call(&client, "find_trails", json!({"query": "deploy the web applications"})).await;
    assert!(ok, "{text}");
    let (head, rest) = text.split_once('\n').unwrap();
    assert!(head.starts_with("Saved trails for \"deploy the web applications\", ranked by a draw"), "{text}");
    let entry = "1. deploy-web: \"Deploy the web app to staging\"\n   saved by ant lead; success 75% over 2 ratings on \
                 matching tasks (1 worked, 1 partly, 0 failed)\n   - ";
    assert!(rest.starts_with(entry), "{text}");
    assert!(!text.contains("deploy-db") && !text.contains("count-up"), "only the trails matching: {text}");
    assert!(text.ends_with("once it works, save_trail saves it for the colony."), "{text}");
    let (ok, text) = call(&client, "find_trails", json!({"query": "migrating databases"})).await;
    assert!(
        ok && text.contains("\n1. deploy-db: \"Migrate the database schema\"\n   saved by ant lead; worth exploring")
    );
    for (args, refused) in [
        (json!({"query": "the"}), "the query has no words"),
        (json!({"query": "deploy", "limit": 21}), "limit 21: from 1 to 20"),
    ] {
        let (ok, text) = call(&client, "find_trails", args).await;
        assert!(!ok && text.contains(refused), "{text}");
    }

    untrusted_threads_rate_only_their_run(&mcp, &mut lead, &client, &first).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn same_turn_navigation_and_rating_suppress_both_wakes_including_inline_runs() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-rating-inline-wakes");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let human = ants_test_support::human();
    let asked = Envelope::new(human.clone(), ant("lead"), "navigate and rate").with_owner(Some(human));
    let (client, _turn) = handling(&mcp, &asked).await;
    let (ok, text) = run_trail(&client, json!({"goal": "Find a saved trail"})).await;
    assert!(ok, "{text}");
    let run = started(&text);
    let wake = lead.wake().await;
    assert!(!lead.trails.take(&wake).await.unwrap());
    let (ok, text) = call(&client, "navigate", json!({"action": "finish", "reason": "done"})).await;
    assert!(ok, "{text}");
    assert!(lead.trails.take(&wake).await.unwrap(), "the navigator already finished on this thread");
    let invited = lead.invitation_of(&run).await;
    assert!(!lead.trails.take(&invited).await.unwrap(), "an ended and unrated conductor still wakes");
    let (ok, text) = rate(&client, &run, "worked", "test queued trail ratings", "done").await;
    assert!(ok, "{text}");
    assert!(lead.trails.take(&invited).await.unwrap(), "the conductor rated on the same thread");
    assert!(lead.header(&run).await.rated_at.is_some());

    let script = "meta = {\"name\": \"inline\", \"description\": \"inline\", \"phases\": []}\n1\n";
    let (ok, text) = run_trail(&client, json!({"script": script, "wait": true})).await;
    assert!(ok, "{text}");
    let inline = ended_run(&text);
    let (ok, text) = rate(&client, &inline, "worked", "test queued inline ratings", "done").await;
    assert!(ok && text.contains("ran an inline script"), "{text}");
    assert!(lead.header(&inline).await.rated_at.is_some(), "an inline run stores its rating too");
    let again = rate(&client, &inline, "partly", "test queued inline ratings", "revised").await;
    assert!(again.0, "{}", again.1);
    assert!(lead.trails.take(&invited).await.unwrap(), "the earlier run remains rated");
    drop(lead);
    let restarted = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(restarted.trails.invites(&invited).await);
    assert!(restarted.trails.take(&invited).await.unwrap(), "a restart still recognizes the already-rated invitation");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_resumed_run_gives_up_the_previous_invitation_and_invites_again_at_its_new_end() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let limits = TrailLimits { steps: 1, ..TrailLimits::default() };
    let run = lead.start("await agent(\"first\", ant=\"dev\")\nawait agent(\"second\", ant=\"dev\")\n", limits).await;
    let first = lead.step().await;
    assert!(lead.reply(&first, "one").await);
    assert!(matches!(lead.ended(&run).await, RunState::Failed { limit: Some(RunLimit::Steps), .. }));
    let old = lead.invitation_of(&run).await;
    let old_end = lead.header(&run).await.ended_at.unwrap();
    assert!(!lead.trails.take(&old).await.unwrap(), "the failed run is not yet rated");
    lead.trails
        .rate(&lead.header(&run).await, RatingOutcome::Failed, "test resume ratings", "at the limit")
        .await
        .unwrap();
    assert!(lead.trails.take(&old).await.unwrap());

    let raised = TrailLimits { steps: 2, ..limits };
    lead.trails.resume(&run, &ants_test_support::human(), Some(raised)).await.unwrap();
    let header = lead.header(&run).await;
    assert_eq!((header.ended_at, header.last_end_at, header.rated_at), (None, Some(old_end), None));
    assert!(lead.trails.take(&old).await.unwrap(), "the old end is no longer current after resume");
    let second = lead.step().await;
    assert_eq!(second.text, "second");
    assert!(lead.reply(&second, "two").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("two") });
    let new = lead.invitation_of(&run).await;
    assert_ne!(old.id, new.id);
    assert!(!lead.trails.take(&new).await.unwrap(), "the new end still needs a rating");
}

/// On a thread a webhook started, `lead` rates only the run reporting on it, `first` being another of its runs, which
/// the trusted `client` rates, and while handling the invitation to rate one of the runs reporting there, only that
/// one; `find_trails` reads from there all the same.
async fn untrusted_threads_rate_only_their_run(mcp: &Mcp, lead: &mut Conductor, client: &Client, first: &RunId) {
    let hooked = Envelope::new(ant("github"), ant("lead"), "an issue")
        .with_owner(Some(ants_test_support::human()))
        .from_webhook();
    let (untrusted, _hooked) = handling(mcp, &hooked).await;
    let (ok, text) = run_trail(&untrusted, json!({"name": "deploy-web", "args": {"n": 1}})).await;
    assert!(ok, "{text}");
    let hooked_run = started(&text);
    lead.ended(&hooked_run).await;
    let invited = lead.invitation_of(&hooked_run).await;
    assert_eq!(invited.thread_id, hooked.thread_id);
    assert_eq!(invited.allow, Some(WEBHOOK_ALLOW.map(str::to_owned).to_vec()), "narrowed as the run's thread is");
    let (ok, text) = rate(&untrusted, &hooked_run, "failed", "triaging an issue", "wrong trail").await;
    assert!(ok && text.starts_with(&format!("Rated run {hooked_run} failed for trail deploy-web")), "{text}");
    let (ok, text) = rate(&untrusted, first, "failed", "triaging an issue", "wrong trail").await;
    assert!(!ok && text.contains("this thread is untrusted"), "another run than the thread's: {text}");
    let other = Envelope::new(ant("github"), ant("lead"), "another issue").from_webhook();
    let (elsewhere, _other) = handling(mcp, &other).await;
    let (ok, text) = rate(&elsewhere, &hooked_run, "worked", "triaging an issue", "right").await;
    assert!(!ok && text.contains("this thread is untrusted"), "{text}");
    let (ok, text) = rate(client, &hooked_run, "partly", "triaging an issue", "half right").await;
    assert!(ok && text.contains("It replaces the earlier rating (failed)."), "a trusted thread rates any: {text}");
    let (ok, text) = call(&untrusted, "find_trails", json!({"query": "deploying web apps"})).await;
    assert!(ok && text.contains("1. deploy-web") && !text.contains("save_trail"), "{text}");
    let ratings = DirectKv::new(&lead.js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
    let key = trail_rating_key(&"deploy-web".parse().unwrap(), &ant("lead"), &hooked_run);
    let stored: TrailRating = serde_json::from_slice(&ratings.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(stored.untrusted, "a webhook's run is untrusted, whichever thread rates it");
    let (ok, text) = call(client, "find_trails", json!({"query": "triaging an issue"})).await;
    assert!(ok && text.contains("1 partly, 0 failed, 1 of untrusted runs)"), "{text}");
    assert!(text.contains("\n   - partly, an untrusted run's, "), "{text}");

    let (ok, text) = run_trail(&untrusted, json!({"name": "deploy-web", "args": {"n": 2}})).await;
    assert!(ok, "{text}");
    let again = started(&text);
    lead.ended(&again).await;
    assert_eq!(invited.rating_of.as_ref(), Some(&hooked_run), "the invitation names its run");
    let (inviting, _invited) = handling(mcp, &invited).await;
    let (ok, text) = rate(&inviting, &again, "worked", "triaging an issue", "right").await;
    assert!(!ok && text.contains("only that one"), "another run reporting on the thread: {text}");
    let (ok, text) = rate(&inviting, &hooked_run, "worked", "triaging an issue", "right").await;
    assert!(ok, "{text}");
}

#[tokio::test]
async fn rate_trail_rates_no_trail_removed_since_the_run_and_those_still_saved_as_before() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-ratings-removed");
    let lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let human = ants_test_support::human();
    let asked = Envelope::new(human.clone(), ant("lead"), "deploy").with_owner(Some(human.clone()));
    let (client, _turn) = handling(&mcp, &asked).await;
    let mut runs = Vec::new();
    for name in ["deploy-web", "deploy-db"] {
        let script = described("Deploy the web app");
        let (ok, text) = call(&client, "save_trail", json!({"name": name, "script": script})).await;
        assert!(ok, "{text}");
        let (ok, text) = run_trail(&client, json!({"name": name, "args": {"n": 1}, "wait": true})).await;
        assert!(ok, "{text}");
        runs.push(ended_run(&text));
    }

    // Removed as `ants trail rm` removes it: the trail, then its tips and ratings.
    let trails = lead.js.get_key_value(TRAILS_BUCKET).await.unwrap();
    trails.delete("deploy-web").await.unwrap();
    for bucket in [TRAIL_TIPS_BUCKET, TRAIL_RATINGS_BUCKET] {
        let stream = lead.js.get_stream(format!("KV_{bucket}")).await.unwrap();
        stream.purge().filter(format!("$KV.{bucket}.deploy-web.>")).await.unwrap();
    }
    let (ok, text) = rate(&client, &runs[0], "worked", "deploying web apps", "it shipped").await;
    let said = format!("Run {} put no rating: trail deploy-web, which it took, is no longer saved.", runs[0]);
    assert!(ok && text.starts_with(&said), "{text}");
    let ratings = DirectKv::new(&lead.js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
    let key = trail_rating_key(&"deploy-web".parse().unwrap(), &ant("lead"), &runs[0]);
    assert!(ratings.get(&key).await.unwrap().is_none(), "no rating under the removed name");

    let (ok, text) = rate(&client, &runs[1], "worked", "deploying web apps", "it shipped").await;
    let rated = format!("Rated run {} worked for trail deploy-db (task: \"deploying web apps\").", runs[1]);
    assert!(ok && text == rated, "a trail still saved is rated as before: {text}");
    let key = trail_rating_key(&"deploy-db".parse().unwrap(), &ant("lead"), &runs[1]);
    let stored: TrailRating = serde_json::from_slice(&ratings.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!stored.untrusted, "a human's thread's run is trusted");
    std::fs::remove_dir_all(&dir).unwrap();
}
