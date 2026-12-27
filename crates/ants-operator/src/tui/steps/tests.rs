//! Tests of native chat trail step reads and their refreshes.

use ants_proto::{
    Role, RunState, TrailRun, TrailRunIndex, TrailStepThread, trail_runs_index_key, trail_thread_step_key,
};
use chrono::Utc;

use super::*;
use crate::connection::Nats;
use crate::test_support::Server;
use crate::test_support::live::user;

#[tokio::test]
async fn a_human_reads_the_runs_of_the_thread_shown_and_again_soon_after_one_is_heard_of() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&user("alice"), Role::Human);
    let (_alice, js) = Nats::new(&server.url, Some(&creds), None, None).unwrap().connect("test").await.unwrap();
    let lead = user("lead");
    let (_lead, lead_js) = server.connect(&lead).await;
    let put = async |key: String, value: serde_json::Value| {
        let payload = serde_json::to_vec(&value).unwrap().into();
        lead_js.publish(format!("$KV.{TRAIL_RUNS_BUCKET}.{key}"), payload).await.unwrap().await.unwrap();
    };
    let run = |trail: &str| ants_test_support::trail_run(&lead, Some(trail), RunState::Running, Utc::now());
    let (stepped, other) = (run("review"), run("other"));
    let (thread, own, elsewhere) =
        (stepped.thread.clone(), ants_proto::ThreadId::generate(), ants_proto::ThreadId::generate());
    let fresh = TrailRun { thread: thread.clone(), ..run("fix-ci") };
    for run in [&stepped, &fresh, &other] {
        put(run.key(), serde_json::to_value(run).unwrap()).await;
    }
    for (run, step) in [(&stepped, &own), (&other, &elsewhere)] {
        let marker = TrailStepThread {
            run: run.run.clone(),
            call: 1,
            to: user("dev-b"),
            run_thread: run.thread.clone(),
            label: None,
            phase: None,
        };
        put(trail_thread_step_key(&lead, &run.thread, step), serde_json::to_value(marker).unwrap()).await;
    }

    let mut io = Io::new(js);
    let mut shown = Shown { thread: thread.clone(), ants: vec![lead.clone()], heard: 0 };
    io.watch(Some(shown.clone()));
    let trails = async |io: &mut Io| {
        let Event(of, found) = io.next().await;
        let mut found = found.unwrap();
        assert_eq!((&of, found.len()), (&thread, 1));
        let on = found.remove(0).1;
        assert_eq!(on.steps.iter().map(|s| &s.thread).collect::<Vec<_>>(), [&own], "the thread's alone");
        on.runs.into_iter().map(|run| run.trail).collect::<Vec<_>>()
    };
    assert_eq!(trails(&mut io).await, ["review"]);

    let index = TrailRunIndex { runs: vec![stepped.run.clone(), fresh.run.clone(), other.run.clone()] };
    put(trail_runs_index_key(&lead), serde_json::to_value(index).unwrap()).await;
    shown.heard = 1;
    io.watch(Some(shown));
    assert_eq!(trails(&mut io).await, ["review", "fix-ci"], "one with no step yet, not another thread's");
}
