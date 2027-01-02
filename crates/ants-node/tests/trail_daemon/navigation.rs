//! A run's navigator across restarts and ants: a fork wakes it once, a restarted conductor waking it when the first
//! could not and never again once it did; a route change asked under the trail's `route_changes` ask is put to it, to
//! take or refuse, trail_status and status updates on the run's thread telling the wait; the colony's navigator takes over from the conductor, answering with the navigate tool in a notice
//! to the conductor, a refusal coming back on the run's thread; and navigate on a thread where no run waits is refused.

use ants_daemon::colony::settings;
use ants_proto::{ChangeKind, MoveKind, Mover, Navigate, NavigateAction, NavigationKind, NavigationWait};

use super::children::human_origin;
use super::forks::{answer_now, navigate, start_triage, write_triage};
use super::moves::{ASKS, asking, change, save};
use super::nested::{channel_outbox, serve};
use super::tip_tools::ant_mcp_sending;
use super::*;

#[tokio::test]
async fn a_fork_wakes_its_navigator_once_across_restarts() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-navigation-restart");
    write_triage(&dir);
    let humans = Registry::new(ants_test_support::human());
    let mut first =
        conductor_refusing(&server, &ants_binary(), Vec::new(), humans, Some(dir.clone()), Some(ant("lead"))).await;
    let (run, thread) = start_triage(&mut first, "bug").await;
    eventually("the run waits on its navigator", async || first.header(&run).await.navigation.is_some()).await;
    assert!(!first.header(&run).await.navigation.unwrap().woken, "the wake could not be sent");
    drop(first);

    let mut second = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let woken = second.wake().await;
    assert_eq!((&woken.to, &woken.thread_id), (&ant("lead"), &thread));
    assert_eq!(woken.navigates.as_deref().unwrap().run, run);
    eventually("the wake is stored sent", async || {
        second.header(&run).await.navigation.is_some_and(|navigation| navigation.woken)
    })
    .await;
    assert!(second.wakes_no_one().await);
    drop(second);

    let mut third = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(third.wakes_no_one().await, "a navigator woken is not woken again");
    let finish = navigate(&run, NavigateAction::Finish, "nothing to fix after all");
    answer_now(&third.trails, &ant("lead"), finish).await.unwrap();
    assert_eq!(third.result(&run).await, Value::Null);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_detour_asks_again_and_only_its_latest_navigation_wake_is_current() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-navigation-current");
    write_triage(&dir);
    save(&dir, "check", &[], None, "1\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let (run, _) = start_triage(&mut lead, "bug").await;
    let first = lead.wake().await;
    assert!(!lead.trails.take(&first).await.unwrap(), "the current navigator still gets its wake");
    let forged = Envelope { id: ants_proto::Uuid::now_v7(), ..first.clone() };
    assert!(!lead.trails.take(&forged).await.unwrap(), "a forged wake is not silently taken");
    let detour = Navigate { trail: Some("check".parse().unwrap()), ..navigate(&run, NavigateAction::Detour, "check") };
    answer_now(&lead.trails, &ant("lead"), detour).await.unwrap();
    let second = lead.wake().await;
    assert_eq!(second.navigates.as_ref().unwrap().run, run);
    assert_ne!(first.navigates.as_ref().unwrap().since, second.navigates.as_ref().unwrap().since);
    assert!(lead.trails.take(&first).await.unwrap(), "the earlier navigation no longer prompts");
    assert!(!lead.trails.take(&second).await.unwrap(), "the detour asks the navigator again");
    answer_now(&lead.trails, &ant("lead"), navigate(&run, NavigateAction::Finish, "done")).await.unwrap();
    assert!(lead.trails.take(&second).await.unwrap(), "the finished navigator is not prompted");
    assert!(lead.trails.take(&first).await.unwrap(), "nor is the earlier wake prompted");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_route_change_under_ask_waits_for_its_navigator_to_take_or_refuse_it() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-navigation-ask");
    save(&dir, "navigated", &[], Some("ask"), ASKS);
    save(&dir, "lint", &[], None, "await agent(\"lint\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let thread = ThreadId::generate();
    let mut status = lead.client.subscribe(subject::status(&ant("lead"), &thread)).await.unwrap();
    let run = lead.start_saved("navigated", human_origin(), TrailLimits::default(), thread).await;

    let a = lead.step().await;
    assert!(lead.trails.take(&asking(&a, change(ChangeKind::Detour, "lint", "style first"))).await.unwrap());
    assert!(lead.reply(&a, "A").await);
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().kind, NavigationKind::Request);
    assert!(woken.text.contains("to decide a route change asked at navigated"), "{}", woken.text);
    assert!(woken.text.contains("dev asks a detour to lint once step 0 is answered: style first"), "{}", woken.text);
    assert!(lead.sends_no_step().await, "the run waits on its navigator");
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let asked =
        Envelope::new(ants_test_support::human(), ant("lead"), "status").with_owner(Some(ants_test_support::human()));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let (ok, text) = call(&client, "trail_status", json!({"run": run.as_str()})).await;
    let waits = "It waits on its navigator lead to take or refuse the detour to lint dev asked: style first, asked ";
    assert!(ok && text.contains(waits) && text.contains(", woken; its navigator answers with navigate."), "{text}");
    let (ok, text) = call(&client, "trail_status", json!({})).await;
    assert!(ok && text.contains("; waits on its navigator lead (request)"), "{text}");
    let go = Navigate { trail: Some("lint".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "lint") };
    let refused = answer_now(&lead.trails, &ant("lead"), go).await.unwrap_err();
    assert!(refused.contains("take or refuse it"), "{refused}");
    let done = answer_now(&lead.trails, &ant("lead"), navigate(&run, NavigateAction::Refuse, "not now")).await.unwrap();
    assert_eq!(done, "Refused the detour to lint.");
    let mut told: Vec<Option<NavigationWait>> = Vec::new();
    while told.len() < 3 {
        let event = tokio::time::timeout(ants_test_support::PATIENCE, status.next()).await.expect("a status").unwrap();
        let event: StatusEvent = serde_json::from_slice(&event.payload).unwrap();
        if let StatusUpdate::Navigation { run: of, navigation } = event.update {
            assert_eq!(of, run);
            told.push(navigation);
        }
    }
    let asked = told[0].as_ref().expect("the run starts waiting");
    let put = asked.change.as_ref().expect("the route change put to the navigator");
    assert_eq!((asked.navigation.kind, asked.navigation.woken), (NavigationKind::Request, false));
    assert_eq!((put.kind, put.place(), put.by.as_str()), (ChangeKind::Detour, "lint".to_owned(), "dev"));
    assert!(told[1].as_ref().is_some_and(|woken| woken.navigation.woken), "its navigator woken: {told:?}");
    assert_eq!(told[2], None, "it no longer waits once its navigator refused");
    let told = lead.notes(&a.thread_id, 1).await;
    assert!(told[0].contains("is refused: its navigator lead refused it: not now"), "the asking ant is told: {told:?}");

    let b = lead.step().await;
    assert_eq!(b.text, "b", "the script goes on with the step's answer");
    assert!(lead.trails.take(&asking(&b, change(ChangeKind::Switch, "lint", "lint instead"))).await.unwrap());
    assert!(lead.reply(&b, "B").await);
    let woken = lead.wake().await;
    assert!(woken.text.contains("dev asks a switch to lint once step 1 is answered"), "{}", woken.text);
    let done = answer_now(&lead.trails, &ant("lead"), navigate(&run, NavigateAction::Take, "fine")).await.unwrap();
    assert_eq!(done, "Took the switch to lint.");
    let lint = lead.step().await;
    assert_eq!((lint.text.as_str(), &lint.to), ("lint", &ant("ops")));
    assert!(lead.reply(&lint, "clean").await);
    assert_eq!(lead.result(&run).await, json!("clean"));
    let header = lead.header(&run).await;
    assert_eq!(header.route.len(), 2);
    assert_eq!(header.route[1].via.kind, MoveKind::Switch);
    assert_eq!(header.route[1].via.by, Mover::Ant { ant: ant("dev") }, "the move is the asking ant's");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_colony_s_navigator_takes_over_and_answers_with_the_navigate_tool() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let (_, js) = ants_daemon::bus::connect(&server.url, None, None, &ants_test_support::human(), "set").await.unwrap();
    js.create_stream(hub::colony_settings_config()).await.unwrap();
    let kv = settings::open(&js, None).await.unwrap();
    settings::modify(&kv, &ants_test_support::human(), |settings| settings.navigator = Some(ant("nav"))).await.unwrap();
    let dir = scratch_dir("trail-navigation-colony");
    let saved = dir.join("saved");
    std::fs::create_dir_all(&saved).unwrap();
    write_triage(&saved);
    let colony = vec![colony_entry("nav", &[])];
    let mut lead = conductor_saving(&server, &ants_binary(), colony, Some(saved.clone())).await;
    let (run, thread) = start_triage(&mut lead, "bug").await;
    let woken = lead.wake().await;
    assert_eq!((&woken.from, &woken.to), (&ant("lead"), &ant("nav")), "the colony's navigator is woken");
    assert!(woken.text.contains("waits on its navigator, nav, at a fork"), "{}", woken.text);
    let refused = answer_now(&lead.trails, &ant("lead"), navigate(&run, NavigateAction::Finish, "mine")).await;
    assert_eq!(refused.unwrap_err(), format!("run {run} waits on nav as its navigator, not on lead"));

    let (outbox, mut nav_sent) = channel_outbox();
    let (nav_trails, nav) = ant_mcp_sending(&server, "nav", &dir, &saved, outbox).await;
    let serving = serve(&nav_trails);
    let elsewhere = mcp_client(&nav, &ThreadId::generate()).await;
    let (ok, text) = call(&elsewhere, "navigate", json!({"action": "finish", "reason": "done"})).await;
    assert!(!ok && text.starts_with("no trail run on this thread waits on this ant"), "{text}");

    let held = nav.begin(&woken);
    let client = mcp_client(&nav, &thread).await;
    let (ok, text) = call(&client, "navigate", json!({"action": "take", "reason": "why not"})).await;
    assert!(ok, "{text}");
    let notice = nav_sent.recv().await.unwrap();
    assert_eq!((notice.notice, &notice.to), (Some(NoticeKind::Navigate), &ant("lead")));
    assert!(lead.trails.take(&notice).await.unwrap());
    let told = lead.wake().await;
    assert_eq!(told.to, ant("nav"));
    assert_eq!(told.navigates.unwrap().since, woken.navigates.as_deref().unwrap().since, "the same navigation");
    assert!(told.text.contains(&format!("Run {run} refused the navigate of nav: run {run} waits on no route change")));

    let (ok, text) =
        call(&client, "navigate", json!({"action": "go", "trail": "fix", "reason": "the map says fix"})).await;
    assert!(ok, "{text}");
    let notice = nav_sent.recv().await.unwrap();
    assert!(lead.trails.take(&notice).await.unwrap());
    let step = lead.step().await;
    assert_eq!(step.text, "fix ants-1");
    let header = lead.header(&run).await;
    assert_eq!(header.route[1].via.by, Mover::Ant { ant: ant("nav") });
    assert_eq!(header.route[1].via.reason.as_deref(), Some("the map says fix"));
    drop(held);
    serving.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}
