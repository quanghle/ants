//! Native chat integration tests.
use crate::connection::Nats;
use crate::test_support::live::user;
use crate::tui::exec::{self, Ctx, Exec};
use crate::tui::notify::Job;
use ants_proto::{Role, ThreadId};
use std::time::Duration;

/// The jobs snooze, show and resume the human's notifications on every device as `ants notify` does, through the
/// same store and lines.
#[tokio::test]
async fn the_notify_jobs_snooze_show_and_resume_as_ants_notify_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let alice = user("alice");
    let creds = server.creds_as(&alice, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    let ctx = Ctx {
        client,
        js: js.clone(),
        me: nats.me.clone(),
        domain: None,
        meta: Err("unused".into()),
        sealing: crate::people::sealed::Sealing::of(&nats),
        account: None,
        keyring: None,
        admin: Err("unused".into()),
        reach: nats.reach(),
        forge: None,
    };
    let mut exec = Exec::new(ctx);
    let mut done = async |job| {
        exec.run(job, String::new());
        exec.next().await.command().result
    };

    assert_eq!(done(exec::Job::Notify(Job::Status)).await.unwrap().line, "not snoozed");
    let snoozed = done(exec::Job::Notify(Job::Snooze(Duration::from_hours(1)))).await.unwrap().line;
    assert!(
        snoozed.starts_with("notifications of alice snoozed until ") && snoozed.ends_with(", on every device"),
        "{snoozed}"
    );
    let prefs = crate::people::quiet::prefs(&js, &alice).await.unwrap();
    assert!(prefs.snoozed(chrono::Utc::now() + chrono::TimeDelta::minutes(59)), "stored for every device");
    let thread = ThreadId::generate();
    done(exec::Job::Mute { thread: thread.clone(), hold: Duration::from_hours(2) }).await.unwrap();
    let held = done(exec::Job::Notify(Job::Status)).await.unwrap();
    assert!(held.line.starts_with("snoozed until ") && held.line.ends_with(", 1 muted thread: the pager lists them"));
    assert!(held.page.unwrap().contains(&format!("muted thread {thread} until ")));
    assert_eq!(done(exec::Job::Notify(Job::Resume)).await.unwrap().line, "notifications of alice resumed");
    assert_eq!(done(exec::Job::Notify(Job::Resume)).await.unwrap().line, "notifications of alice were not snoozed");
    let refused = done(exec::Job::Notify(Job::Snooze(Duration::ZERO))).await.unwrap_err();
    assert_eq!(format!("{refused:#}"), "snooze: from 1s to 365d");
    assert_eq!(
        done(exec::Job::Notify(Job::Status)).await.unwrap().line,
        "not snoozed, 1 muted thread: the pager lists them"
    );
}
