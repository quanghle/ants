//! Milestones in a throwaway colony: boards `ants`, `hub` and `web`, each of its own team with a lead ant and a worker
//! ant, the leads served by one daemon whose stub harnesses call the `milestone` tool as asked, the workers by another
//! whose stub harnesses work each task as its title plans it (`tasks/stub.rs`), and `ants-server serve` keeping the
//! log as the task keeper. A human drives the CLI, the leads the MCP tool, against the same keeper.
//!
//! Without a focus the workers start by priority (the control). Then, the workers' daemon down: a single-board
//! non-release milestone on `web`, focused, and a shared release milestone of `ants` with `hub` and `web` taking part,
//! each board with its own release version; an invitation declined and one left; mutations by a lead of another board
//! refused, as is a dependency cycle. Its activation focuses `ants` and `hub`, `web` keeping its own focus (the
//! conflict), so the shared milestone is pending there. Once the workers' daemon is up: a P0 task first, the fired wait
//! of a task outside the milestone taken up during the focus, the backlog and another milestone's tasks held until the
//! board opts in; assigned and pool bugs outside the focus start with both off, and a backlog bug at freeze; a
//! prerequisite on `web` of a blocker on `hub` that two blockers on `ants` and `web` need started
//! exactly once ahead of a competing higher-priority task. A task waiting on a person is carried over to the next
//! milestone with its attempt and its wait unchanged; with a review of a done blocker and a prerequisite of a scoped
//! task open, the signer, HTTP service (task keeper) and workers' daemon are killed and restarted, the milestone, its
//! pending review and the prerequisite's hold read the same before and after, by the CLI as by the tool, and the backlog's hold alike by
//! `task why` of both; the freeze holds a task but not a bug until an exception; each board's candidate is recorded,
//! verified and signed off; completion clears the focus and the backlog starts, and tags or commits nothing in the
//! ants' repositories. Every task is started exactly once.
//!
//! `ANTS_E2E_MILESTONE_EVIDENCE=DIR` writes what the CLI and the tool read to `DIR`, to compare with the web client's
//! fixtures (`crates/ants-proto/tests/fixtures/milestones`); the chat view's restart test draws three of them
//! (`crates/ants/src/tui/milestones/tests/restart/`).

use std::collections::BTreeMap;
use std::time::Duration;

use ants_test_support::{NatsServer, have, wait_until};
use serde_json::{Value, json};

use super::many::make_repo;
use super::run;
use super::tasks::{Colony, read_turns, stub};

/// How long a step may take: a start waits for its daemon's dispatcher, a turn for the stub's second of delay.
const LONG: Duration = Duration::from_secs(120);
const LOOK: Duration = Duration::from_millis(500);
/// Each board, its team, lead and worker.
const BOARDS: [(&str, &str, &str, &str); 3] = [
    ("ants", "crew-ants", "l-ants", "w-ants"),
    ("hub", "crew-hub", "l-hub", "w-hub"),
    ("web", "crew-web", "l-web", "w-web"),
];

#[expect(clippy::too_many_lines, reason = "one scenario, its steps in order")]
pub fn a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart() {
    let colony = Colony::named("milestones");
    let Some(server) = NatsServer::spawn_with(|nats_dir| {
        colony.ok(colony.base(&["auth", "init"]));
        std::fs::copy(colony.auth.join("server.conf"), nats_dir.join("server.conf")).unwrap();
        format!("jetstream {{ store_dir: {:?} }}\ninclude \"server.conf\"\n", nats_dir.join("js"))
    }) else {
        return;
    };
    let c = Scenario { colony: Colony { url: server.url.clone(), ..colony } };
    c.colony.ok(c.colony.base(&["auth", "user", "alice", "--human", "--out", &c.colony.creds("alice")]));
    for (.., lead, worker) in BOARDS {
        for ant in [lead, worker] {
            c.colony.ok(c.colony.base(&["auth", "user", ant, "--out", &c.colony.creds(ant)]));
        }
    }
    c.alice(&["init"]);
    // Each ant works in a repository, where a release would leave a tag or a ref: completion must leave none.
    let git = have("git");
    let repos: Vec<_> = BOARDS.iter().flat_map(|b| [b.2, b.3]).map(|ant| c.colony.dir.join("work").join(ant)).collect();
    if git {
        repos.iter().for_each(|repo| make_repo(repo));
    }
    let refs_before: Vec<String> = if git { repos.iter().map(|r| refs(r)).collect() } else { Vec::new() };
    let mut signer = c.colony.signer(1);
    let mut service = c.colony.service(1);
    let leads: Vec<&str> = BOARDS.iter().map(|b| b.2).collect();
    let workers: Vec<&str> = BOARDS.iter().map(|b| b.3).collect();
    let tools = std::ffi::OsString::from("1");
    let _leads = c.colony.serve_with("leads", &leads, (stub::TOOLS_ENV, &tools), 1, "");
    let journal = c.colony.dir.clone().into_os_string();
    let serve = |name, ants: &[&str], run| c.colony.serve(name, ants, (stub::TASKS_ENV, &journal), run);
    // The worker of `hub` has a daemon of its own, served throughout: idle as wp closes, it starts h1 and hc as they
    // rank (ants-n2l).
    let serve_workers = |run| serve("workers", &["w-ants", "w-web"], run);
    let mut workers_daemon = serve_workers(1);
    let hub_daemon = serve("hub-worker", &["w-hub"], 1);
    wait_until(LONG, LOOK, || {
        let served = c.colony.served();
        let all = leads.iter().chain(&workers).all(|ant| served.contains(*ant));
        all.then_some(()).ok_or_else(|| format!("{served:?} in the colony\n{}", c.colony.logs()))
    });
    for (board, team, lead, worker) in BOARDS {
        c.alice(&["team", "create", team, "--lead", lead, "--member", worker]);
        c.alice(&["board", "create", board, "--title", "Milestones e2e", "--team", team]);
    }

    drop(workers_daemon);

    // The control, no board focused: the worker starts by priority. A task outside any milestone parks on alice.
    let control =
        [c.task("c1: done", "web", 2, &[]), c.task("c2: done", "web", 1, &[]), c.task("c3: done", "web", 3, &[])];
    let fw = c.task("fw: wait-person alice 30m", "ants", 2, &[]);
    workers_daemon = serve_workers(2);
    for id in &control {
        c.reaches(id, "done");
    }
    c.reaches(&fw, "waiting");
    assert_eq!(
        c.started_on("w-web"),
        [&control[1], &control[0], &control[2]].map(String::clone),
        "no focus: by priority"
    );
    drop(workers_daemon);

    // Planning with the workers' daemon down. A single-board non-release milestone, which `web` focuses on activation.
    let m1 = c.milestone(&["create", "Messages first", "--board", "web"]);
    let wm1 = c.task("wm1: done", "web", 3, &["--milestone", &m1]);
    c.milestone(&["activate", &m1, "--reason", "web's own goal"]);
    // The shared milestone, created by the lead of `ants` with the tool, each board with a release version of its own.
    let ms = c
        .tool(
            "l-ants",
            json!({ "action": "create", "name": "Shared", "board": "ants", "release_version": "0.9.0-e2e" }),
        )
        .unwrap()["milestone"]
        .as_str()
        .unwrap()
        .to_owned();
    for (board, version) in [("hub", "1.4.0-e2e"), ("web", "0.6.0-e2e")] {
        c.tool("l-ants", json!({ "action": "invite", "milestone": ms, "board": board })).unwrap();
        let lead = format!("l-{board}");
        c.tool(&lead, json!({ "action": "accept", "milestone": ms, "board": board, "release_version": version }))
            .unwrap();
    }
    // A side milestone: `hub` declines, `web` accepts then leaves.
    let mx = c.milestone(&["create", "Side", "--board", "ants"]);
    for board in ["hub", "web"] {
        c.milestone(&["invite", &mx, board]);
    }
    c.tool("l-hub", json!({ "action": "decline", "milestone": mx, "board": "hub", "reason": "not this round" }))
        .unwrap();
    c.tool("l-web", json!({ "action": "accept", "milestone": mx, "board": "web" })).unwrap();
    c.tool("l-web", json!({ "action": "leave", "milestone": mx, "board": "web", "reason": "no room" })).unwrap();
    let side = c.show(&mx);
    let part = |board: &str| side["boards"].as_array().unwrap().iter().find(|b| b["board"] == board).cloned();
    assert_eq!(part("hub").map(|b| b["participation"].clone()), Some(json!("declined")), "{side}");
    assert_eq!(part("web").map(|b| b["participation"].clone()), Some(json!("left")), "{side}");

    // The graph: wp (web) blocks h1 (hub), which blocks a1 (ants) and w1 (web), the milestone's blockers, so h1 is a
    // prerequisite reached twice and wp one of h1; hc (hub, P1, no milestone) becomes ready with h1.
    let wp = c.task("wp: done", "web", 2, &[]);
    let h1 = c.task("h1: done", "hub", 3, &["--blocked-by", &wp]);
    let hc = c.task("hc: done", "hub", 1, &["--blocked-by", &wp]);
    let a1 = c.task("a1: done", "ants", 2, &["--blocked-by", &h1]);
    let w1 = c.task("w1: done", "web", 2, &["--blocked-by", &h1]);
    c.milestone(&["scope-add", &ms, &a1, &w1, "--blocker", "--reason", "the release needs them"]);
    let ar = c.task("ar: wait-person alice 30m", "ants", 2, &["--milestone", &ms]);
    let p0 = c.task("p0: done", "ants", 0, &[]);
    let ab = c.task("ab: done", "ants", 2, &[]);
    let mn = c.milestone(&["create", "Next", "--board", "ants"]);
    let an = c.task("an: done", "ants", 2, &["--milestone", &mn]);
    // The freeze's tasks, in no one's hands until the freeze.
    let ft = c.task_for("ft: done", "ants", 2, None, &["--milestone", &ms]);
    let fx = c.task_for("fx: done", "ants", 2, None, &["--milestone", &ms, "--kind", "bug"]);
    c.alice(&["milestone", "policy", "hub", "--spillover", "off", "--backlog", "on"]);

    // Refused: a lead of another board scoping a task of `ants`, activating a milestone `ants` owns; a cycle.
    let refused = c.tool("l-hub", json!({ "action": "scope_add", "milestone": ms, "tasks": [ab] })).unwrap_err();
    assert!(refused.contains("not allowed") || refused.contains("acts for"), "{refused}");
    let refused = c.tool("l-web", json!({ "action": "activate", "milestone": ms })).unwrap_err();
    assert!(refused.contains("not allowed") || refused.contains("owner"), "{refused}");
    let cycle = c.try_alice(&["task", "add-dependency", &wp, &a1]).unwrap_err();
    assert!(cycle.contains("cycle"), "{cycle}");
    let shown = c.show(&ms);
    assert_eq!(shown["milestone"]["phase"], "planning", "{shown}");

    // Activation: `ants` and `hub` focus on it, `web` keeps its focus, the shared milestone pending there.
    c.tool("l-ants", json!({ "action": "activate", "milestone": ms, "reason": "go" })).unwrap();
    let focus = c.focus(&ms);
    assert_eq!(focus["ants"]["status"], "focused", "{focus}");
    assert_eq!(focus["hub"]["status"], "focused", "{focus}");
    assert_eq!(focus["web"], json!({ "status": "pending", "active_focus": m1, "spillover": false, "backlog": false }));
    assert_eq!(c.hold(&ab)["hold"], "backlog_off");
    assert_eq!(c.hold(&an)["hold"], "spillover_off");
    assert_eq!(c.hold(&wp)["hold"], "backlog_off", "web's own focus holds the shared milestone's prerequisite");

    // The workers' daemon up: P0 first on `ants`, then the milestone's own work; web's focus first on `web`.
    workers_daemon = serve_workers(3);
    for id in [&p0, &wm1] {
        c.reaches(id, "done");
    }
    c.reaches(&ar, "waiting");
    let on_ants = c.started_on("w-ants");
    assert_eq!(on_ants[1..], [p0.clone(), ar.clone()], "{on_ants:?}");
    // The fired wait of a task in no milestone is taken up during the focus, the backlog held all the same.
    c.answer(&fw);
    c.reaches(&fw, "done");
    drop(workers_daemon);
    let back_bug = c.task("back-bug: done", "ants", 2, &["--kind", "bug"]);
    let spill_bug =
        c.task_for("spill-bug: done", "ants", 2, None, &["--kind", "bug", "--milestone", &mn, "--area", "work"]);
    let back_why = c.why(&back_bug);
    let spill_why = c.why(&spill_bug);
    assert_eq!(back_why["dispatch_rank"], "backlog", "{back_why}");
    assert_eq!(
        spill_why["dispatch_rank"],
        "spillover",
        "why {spill_why}; task {}; scope {}",
        c.task_json(&spill_bug),
        c.show(&mn)
    );
    assert_eq!(c.hold(&ab)["hold"], "backlog_off");
    assert_eq!(c.hold(&an)["hold"], "spillover_off");
    workers_daemon = serve_workers(4);
    for id in [&back_bug, &spill_bug] {
        c.reaches(id, "done");
        assert_eq!(c.task_json(id)["task"]["attempts"], 1);
    }
    // `web` focuses on the shared milestone, then completes its own: its prerequisite starts, ahead of no other.
    c.tool("l-web", json!({ "action": "focus", "board": "web", "milestone": ms, "reason": "the release" })).unwrap();
    c.milestone(&["complete", &m1, "--reason", "delivered"]);
    assert_eq!(c.focus(&ms)["web"]["status"], "focused");
    // wp done makes h1 and hc due at once to the idle worker of `hub`: started as they rank, whatever their ids.
    c.reaches(&wp, "done");
    for id in [&h1, &hc, &a1, &w1] {
        c.reaches(id, "done");
    }
    let on_hub = c.started_on("w-hub");
    assert_eq!(on_hub, [h1.clone(), hc.clone()], "the prerequisite ahead of a higher priority, started once");
    assert!(c.started_on("w-web").ends_with(&[wm1.clone(), wp.clone(), w1.clone()]));

    // Rollover during active work: ar, waiting on alice, goes to the next milestone, its attempt and wait unchanged.
    let before = c.task_json(&ar)["task"].clone();
    c.milestone(&["carryover", &ms, &ar, "--to", &mn, "--reason", "next round"]);
    let after = c.task_json(&ar)["task"].clone();
    assert_eq!(
        (&after["state"], &after["attempt"], &after["wait"]),
        (&before["state"], &before["attempt"], &before["wait"])
    );
    // Spillover: off held the next milestone's task, on starts it.
    assert!(!c.started_on("w-ants").contains(&an));
    c.alice(&["milestone", "policy", "ants", "--spillover", "on", "--backlog", "off"]);
    c.reaches(&an, "done");

    // The opposite assignments of the earlier outside bugs: pooled backlog and assigned spillover, both flags off.
    drop(workers_daemon);
    c.alice(&["milestone", "policy", "ants", "--spillover", "off", "--backlog", "off"]);
    let pool_back = c.task_for("pool-back: done", "ants", 2, None, &["--kind", "bug", "--area", "work"]);
    let assigned_spill = c.task("assigned-spill: done", "ants", 4, &["--kind", "bug", "--milestone", &mn]);
    let held_spill = c.task("held-spill: done", "ants", 1, &["--milestone", &mn]);
    for (id, rank) in [(&pool_back, "backlog"), (&assigned_spill, "spillover")] {
        let why = c.why(id);
        assert_eq!((&why["dispatch_rank"], &why["focus_hold"]), (&json!(rank), &Value::Null), "{why}");
    }
    assert_eq!(c.hold(&held_spill)["hold"], "spillover_off");
    workers_daemon = serve_workers(5);
    for id in [&pool_back, &assigned_spill] {
        c.reaches(id, "done");
    }
    let on_ants = c.started_on("w-ants");
    assert!(
        on_ants.iter().position(|t| t == &assigned_spill).unwrap()
            < on_ants.iter().position(|t| t == &pool_back).unwrap()
    );
    assert!(!on_ants.contains(&held_spill));
    c.alice(&["milestone", "policy", "ants", "--spillover", "on", "--backlog", "off"]);
    c.reaches(&held_spill, "done");

    // Open across the restart: a review of the blocker a1, done, and fp, a prerequisite of ft in the next milestone,
    // in no one's hands.
    let review = c.task_for("Review a1", "ants", 2, None, &["--parent", &a1, "--kind", "review"]);
    let fp = c.task_for("fp: done", "ants", 2, None, &["--milestone", &mn]);
    c.alice(&["task", "add-dependency", &ft, &fp]);

    // Restart: the signer, HTTP service (task keeper) and workers' daemon read the same milestone, as the tool does.
    let read = c.show(&ms);
    let counts = &read["overall"]["counts"];
    assert_eq!(
        (&counts["pending_reviews"], &counts["blockers_unlanded_or_review"], &counts["blockers_done"]),
        (&json!(1), &json!(1), &json!(1)),
        "a1 done with its review open: {counts}"
    );
    assert_eq!(row(&read, &a1)["pending_reviews"][0]["id"], review, "{read}");
    assert_eq!(
        row(&read, &ft)["waiting_on_prereqs"],
        json!([{ "kind": "visible", "task": fp, "board": "ants", "state": "open" }])
    );
    let why_ft = c.why(&ft);
    assert_eq!(why_ft["waiting_on_prereqs"][0]["task"], fp, "{why_ft}");
    let why_ab = c.hold(&ab);
    let held_ab = json!({ "hold": "backlog_off", "board": "ants", "focus": ms, "focus_name": "Shared" });
    assert_eq!(why_ab, held_ab, "ants' focus holds its backlog");
    let tool_held_ab =
        format!("held: backlog off: board ants focuses on {ms} (Shared), and the task is in no milestone");
    assert_eq!(c.tool_hold(&ab), tool_held_ab, "the tool's why names the hold the CLI's does");
    drop(workers_daemon);
    drop(signer);
    drop(service);
    signer = c.colony.signer(2);
    service = c.colony.service(2);
    workers_daemon = serve_workers(6);
    let again = wait_until(LONG, LOOK, || c.try_show(&ms));
    assert_eq!(without(&again, &["as_of"]), without(&read, &["as_of"]), "the milestone replays as it was");
    assert_eq!(c.hold(&ab), why_ab);
    assert_eq!(c.tool_hold(&ab), tool_held_ab, "and after the restart");
    assert_eq!(without(&c.why(&ft), &["as_of", "log_seq"]), without(&why_ft, &["as_of", "log_seq"]));
    assert_eq!(c.task_json(&ar)["task"]["wait"], before["wait"], "the live wait's deadline survives the restart");
    let by_tool = c.tool("l-ants", json!({ "action": "show", "milestone": ms, "all": true })).unwrap();
    assert_eq!(
        without(&by_tool, &["as_of", "viewer"]),
        without(&again, &["as_of", "viewer"]),
        "CLI and tool read alike"
    );
    let typed: ants_proto::TaskReadOutcome = serde_json::from_value(again.clone()).expect("the shared snapshot");
    assert!(matches!(typed, ants_proto::TaskReadOutcome::Milestone(_)));
    // The review approved and the prerequisite done release both.
    c.alice(&["task", "close", &review, "--reason", "approved", "--verdict", "approve"]);
    c.alice(&["task", "assign", &fp, "ant:w-ants"]);
    c.reaches(&fp, "done");
    let counts = c.show(&ms)["overall"]["counts"].clone();
    assert_eq!((&counts["pending_reviews"], &counts["blockers_done"]), (&json!(0), &json!(2)), "{counts}");
    assert_eq!(c.why(&ft)["waiting_on_prereqs"], json!([]));

    // The freeze holds a task of the milestone, not a bug, until an exception.
    c.tool("l-ants", json!({ "action": "freeze", "milestone": ms, "reason": "release candidate next" })).unwrap();
    for id in [&ft, &fx] {
        c.alice(&["task", "assign", id, "ant:w-ants"]);
    }
    c.reaches(&fx, "done");
    assert_eq!(c.hold(&ft)["hold"], "frozen");
    assert!(!c.started_on("w-ants").contains(&ft));
    c.alice(&["milestone", "policy", "ants", "--spillover", "off", "--backlog", "off"]);
    drop(workers_daemon);
    let frozen_bug = c.task("frozen-bug: done", "ants", 2, &["--kind", "bug"]);
    assert_eq!(c.why(&frozen_bug)["dispatch_rank"], "backlog");
    workers_daemon = serve_workers(7);
    c.reaches(&frozen_bug, "done");
    c.tool("l-ants", json!({ "action": "grant_exception", "milestone": ms, "task": ft, "reason": "small" })).unwrap();
    c.reaches(&ft, "done");

    // Each board's candidate: recorded, verified with the work it holds, signed off; by the CLI and by the tools.
    for (board, version, commit, tasks) in [
        ("ants", "0.9.0-e2e", "a".repeat(40), vec![a1.clone(), ft.clone(), fx.clone()]),
        ("hub", "1.4.0-e2e", "b".repeat(40), vec![h1.clone()]),
        ("web", "0.6.0-e2e", "c".repeat(40), vec![w1.clone()]),
    ] {
        if board == "ants" {
            c.milestone(&["candidate", "record", &ms, board, version, &commit]);
            let mut verify = vec!["candidate", "verify", &ms, board, version, &commit];
            verify.extend(tasks.iter().flat_map(|t| ["--task", t.as_str()]));
            c.milestone(&verify);
            c.milestone(&["candidate", "sign-off", &ms, board, version, &commit]);
            continue;
        }
        let lead = format!("l-{board}");
        let at = json!({ "milestone": ms, "board": board, "version": version, "commit": commit });
        for (action, extra) in [
            ("candidate_record", json!({})),
            ("candidate_verify", json!({ "tasks": tasks })),
            ("candidate_sign_off", json!({})),
        ] {
            let mut args = at.clone();
            args["action"] = json!(action);
            args.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            c.tool(&lead, args).unwrap();
        }
    }
    assert_eq!(c.show(&ms)["milestone"]["phase"], "release_candidate");
    drop(workers_daemon);
    let candidate_bug = c.task_for("candidate-bug: done", "ants", 3, None, &["--kind", "bug", "--area", "work"]);
    assert_eq!(c.why(&candidate_bug)["dispatch_rank"], "backlog");
    assert_eq!(c.hold(&candidate_bug), Value::Null);
    workers_daemon = serve_workers(8);
    c.reaches(&candidate_bug, "done");
    assert_eq!(c.task_json(&candidate_bug)["task"]["attempts"], 1);

    // Completion clears every focus: the backlog held so far starts.
    let before_complete = stub::now_ms();
    c.tool("l-ants", json!({ "action": "complete", "milestone": ms, "reason": "shipped nowhere: a test" })).unwrap();
    let done = c.show(&ms);
    assert_eq!(done["milestone"]["phase"], "complete", "{done}");
    assert!(done["overall"]["ready"].as_bool().unwrap(), "{done}");
    for board in ["ants", "hub", "web"] {
        assert_eq!(c.focus(&ms)[board]["status"], "unfocused");
    }
    c.reaches(&ab, "done");
    let ab_start = c.starts().into_iter().find(|s| s.1 == ab).unwrap().2;
    assert!(ab_start > before_complete, "the backlog started only once nothing was focused");
    let counts = &done["overall"]["counts"];
    assert_eq!(counts["original_committed"], 5, "a1, w1, ar, ft and fx before activation: {counts}");
    assert_eq!(counts["added_after_activation"], 0, "{counts}");
    assert_eq!(counts["carried_over_from_original"], 1, "{counts}");
    assert_eq!(counts["completed_from_original"], 4, "{counts}");
    assert_eq!((&counts["blockers_total"], &counts["blockers_done"]), (&json!(2), &json!(2)), "{counts}");
    assert_eq!(counts["remaining_open"], 0, "{counts}");

    // Every task started once, its one attempt the first; ar still waits on alice, as carried over.
    let all = [
        &control[..],
        &[
            fw,
            wm1,
            wp,
            h1,
            hc,
            a1,
            w1,
            ar.clone(),
            p0,
            ab,
            an,
            ft,
            fx,
            fp,
            back_bug,
            spill_bug,
            frozen_bug,
            pool_back,
            assigned_spill,
            held_spill,
            candidate_bug,
        ],
    ]
    .concat();
    let mut starts: BTreeMap<String, usize> = BTreeMap::new();
    for (_, task, _) in c.starts() {
        *starts.entry(task).or_default() += 1;
    }
    for id in &all {
        assert_eq!(starts.get(id), Some(&1), "{id} started once: {starts:?}");
        assert_eq!(c.task_json(id)["task"]["attempts"], 1, "{id}");
    }
    assert_eq!(c.task_json(&ar)["task"]["state"], "waiting");

    // Completion with release versions, candidates and sign-offs released nothing: no tag, no new ref or commit.
    if git {
        let refs_after: Vec<String> = repos.iter().map(|r| refs(r)).collect();
        assert_eq!(refs_after, refs_before, "completion leaves every repository as it was");
        assert!(refs_after.iter().all(|r| !r.contains("refs/tags/")), "{refs_after:?}");
    }

    if let Some(dir) = std::env::var_os("ANTS_E2E_MILESTONE_EVIDENCE").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&dir).unwrap();
        let dispatch: Vec<Value> =
            c.starts().into_iter().map(|(ant, task, at)| json!({ "ant": ant, "task": task, "at_ms": at })).collect();
        let list = c.milestone_json(&["list", "--all"]);
        for (name, value) in [
            ("cli-show-before-restart.json", read),
            ("cli-show-after-restart.json", again),
            ("tool-show-after-restart.json", by_tool),
            ("cli-show-complete.json", done),
            ("cli-list.json", list),
            ("dispatch.json", json!(dispatch)),
        ] {
            std::fs::write(dir.join(name), serde_json::to_string_pretty(&value).unwrap()).unwrap();
        }
    }
    drop((workers_daemon, hub_daemon, signer, service));
}

/// The colony as the scenario drives it.
struct Scenario {
    colony: Colony,
}

impl Scenario {
    /// `ants ARGS…` as alice, which must succeed: its output.
    fn alice(&self, args: &[&str]) -> String {
        self.colony.ok(self.colony.user("alice", args))
    }

    /// `ants ARGS…` as alice: its output, or its error when it fails.
    fn try_alice(&self, args: &[&str]) -> Result<String, String> {
        let out = run(self.colony.user("alice", args));
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr) + &text(&out.stdout)) }
    }

    /// `ants milestone ARGS… --json` as alice, which must succeed: what it printed.
    fn milestone_json(&self, args: &[&str]) -> Value {
        let mut all = vec!["milestone"];
        all.extend(args);
        all.push("--json");
        serde_json::from_str(self.alice(&all).trim()).unwrap()
    }

    /// `ants milestone ARGS… --json` as alice: the milestone the change names.
    fn milestone(&self, args: &[&str]) -> String {
        self.milestone_json(args)["milestone"].as_str().map_or_default(str::to_owned)
    }

    /// The `milestone` tool called by `lead` with `args`: its JSON, or its refusal.
    fn tool(&self, lead: &str, args: Value) -> Result<Value, String> {
        let answer = self.call(lead, "milestone", &args);
        serde_json::from_str(&answer).map_err(|_| answer)
    }

    /// Tool `tool` called by `lead` with `args`: what it answered.
    fn call(&self, lead: &str, tool: &str, args: &Value) -> String {
        let asked = format!("call {tool} {args}");
        let said = self.alice(&["ask", "--wait", "--timeout", "3m", &format!("@{lead}"), &asked]);
        let (_, answer) =
            said.split_once(&format!("{tool}: ")).unwrap_or_else(|| panic!("{said}\n{}", self.colony.logs()));
        answer.trim().to_owned()
    }

    /// What holds task `id`, as the `task` tool's `why` says it to the lead of `ants`: its `held:` line.
    fn tool_hold(&self, id: &str) -> String {
        let why = self.call("l-ants", "task", &json!({ "action": "why", "task": id }));
        let held = why.lines().find(|l| l.trim_start().starts_with("held: "));
        held.unwrap_or_else(|| panic!("no hold in {why:?}")).trim().to_owned()
    }

    /// A task on `board` at `priority` titled `title`, assigned to the board's worker, with `extra` arguments: its id.
    fn task(&self, title: &str, board: &str, priority: u8, extra: &[&str]) -> String {
        self.task_for(title, board, priority, Some(&format!("ant:w-{board}")), extra)
    }

    /// A task as [`Self::task`] makes one, assigned to `who` or no one.
    fn task_for(&self, title: &str, board: &str, priority: u8, who: Option<&str>, extra: &[&str]) -> String {
        let priority = priority.to_string();
        let mut args = vec!["task", "create", title, "--board", board, "-p", &priority, "--no-trail"];
        if let Some(who) = who {
            args.extend(["--assign", who]);
        }
        args.extend(extra);
        let created = self.alice(&args);
        created.split_whitespace().nth(1).expect(&created).to_owned()
    }

    /// `ants task show ID --json`.
    fn task_json(&self, id: &str) -> Value {
        serde_json::from_str(&self.alice(&["task", "show", id, "--json"])).unwrap()
    }

    /// Wait until task `id` is in `state`.
    fn reaches(&self, id: &str, state: &str) {
        wait_until(LONG, LOOK, || {
            let shown = self.task_json(id);
            (shown["task"]["state"] == state)
                .then_some(())
                .ok_or_else(|| format!("{id} not {state}: {}\n{}", shown["task"], self.colony.logs()))
        });
    }

    /// The milestone `ms` as `ants milestone show --all --json` reads it, or why it cannot yet.
    fn try_show(&self, ms: &str) -> Result<Value, String> {
        let out = self.try_alice(&["milestone", "show", ms, "--all", "--json"])?;
        serde_json::from_str(out.trim()).map_err(|e| format!("{e}: {out}"))
    }

    fn show(&self, ms: &str) -> Value {
        self.try_show(ms).unwrap()
    }

    /// Each board's focus view in milestone `ms`, by board.
    fn focus(&self, ms: &str) -> Value {
        let shown = self.show(ms);
        let boards = shown["boards"].as_array().unwrap().iter();
        Value::Object(boards.map(|b| (b["board"].as_str().unwrap().to_owned(), b["focus"].clone())).collect())
    }

    /// What the keeper says holds task `id`, as `ants task why --json` reads it.
    fn hold(&self, id: &str) -> Value {
        self.why(id)["focus_hold"].clone()
    }

    /// The keeper's answer to `ants task why ID --json`.
    fn why(&self, id: &str) -> Value {
        let why: Value = serde_json::from_str(&self.alice(&["task", "why", id, "--json"])).unwrap();
        why["keeper"].clone()
    }

    /// Alice answering the person's wait of task `id` on its attempt's thread.
    fn answer(&self, id: &str) {
        let attempt = self.task_json(id)["task"]["attempt"].clone();
        let (thread, ant) = (attempt["thread"].as_str().unwrap(), attempt["ant"].as_str().unwrap());
        self.alice(&["ask", "--thread", thread, &format!("@{ant}"), "go", "on"]);
    }

    /// Every start of an attempt the workers' stub harnesses took: the ant, the task and when, in order.
    fn starts(&self) -> Vec<(String, String, i64)> {
        let turns = read_turns(&self.colony.dir);
        let starts = turns.into_iter().filter(|t| t.kind == stub::Kind::Start);
        starts.filter_map(|t| Some((t.ant, t.task?, t.start_ms))).collect()
    }

    /// The tasks `ant` started, in order.
    fn started_on(&self, ant: &str) -> Vec<String> {
        self.starts().into_iter().filter(|s| s.0 == ant).map(|s| s.1).collect()
    }
}

/// The row of task `id` in milestone detail `shown`.
fn row<'a>(shown: &'a Value, id: &str) -> &'a Value {
    let rows = shown["boards"].as_array().unwrap().iter().flat_map(|b| b["tasks"].as_array().unwrap());
    rows.into_iter().find(|t| t["id"] == id).unwrap_or_else(|| panic!("no row {id}: {shown}"))
}

/// Every ref of the repository `repo` and the commit it names, one per line.
fn refs(repo: &std::path::Path) -> String {
    let out = std::process::Command::new("git")
        .args(["for-each-ref", "--format=%(refname) %(objectname)"])
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(out.status.success(), "git for-each-ref: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// `value` without the keys `keys` at any depth.
fn without(value: &Value, keys: &[&str]) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| !keys.contains(&k.as_str()))
                .map(|(k, v)| (k.clone(), without(v, keys)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(|v| without(v, keys)).collect()),
        other => other.clone(),
    }
}
