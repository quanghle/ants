//! Native chat integration tests.
use crate::test_support::live::user;
use crate::tui::exec::{Ctx, Exec, Job};
use ants_proto::Reminder;
use ants_proto::ThreadId;
use chrono::Utc;

/// The job lists every reminder of the human, those not due yet too, soonest due first, with the lines of `ants
/// remind list`.
#[tokio::test]
async fn the_reminders_job_lists_every_reminder_as_ants_remind_list_does() {
    use ants_proto::{Role, ThreadTitle};

    use crate::connection::Nats;
    use crate::threads::thread_meta;

    let Some(server) = crate::test_support::Server::start() else { return };
    let alice = user("alice");
    let creds = server.creds_as(&alice, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    let meta = thread_meta::open(&nats, &js).await.unwrap();
    let ctx = Ctx {
        client,
        js: js.clone(),
        me: nats.me.clone(),
        domain: None,
        meta: thread_meta::open(&nats, &js).await.map_err(|e| format!("{e:#}")),
        sealing: crate::people::sealed::Sealing::of(&nats),
        account: None,
        keyring: None,
        admin: Err("unused".into()),
        reach: nats.reach(),
        forge: None,
    };
    let mut exec = Exec::new(ctx);
    exec.run(Job::Reminders, String::new());
    let none = exec.next().await.command().result.unwrap();
    assert_eq!((none.line.as_str(), none.page), ("no reminders", None));

    let (due, later) = (ThreadId::generate(), ThreadId::generate());
    let now = Utc::now();
    let reminder = |due, note: &str| Reminder { at: now, due, message: None, note: note.into(), pushed: false };
    meta.change_reminders(|reminders| {
        reminders.remind(&later, reminder(now + chrono::TimeDelta::hours(2), ""));
        reminders.remind(&due, reminder(now - chrono::TimeDelta::minutes(1), "check CI"));
        true
    })
    .await
    .unwrap();
    meta.put_title(&ThreadTitle::new(later.clone(), "Deploy", alice).unwrap()).await.unwrap();
    exec.run(Job::Reminders, String::new());
    let listed = exec.next().await.command().result.unwrap();
    assert_eq!(listed.line, "2 reminders, 1 due: the pager lists them");
    let page = listed.page.unwrap();
    let lines: Vec<&str> = page.lines().collect();
    assert!(lines[0].ends_with(&format!(" due thread {due}: check CI")), "{page}");
    assert!(lines[1].ends_with(&format!(" thread {later}: Deploy")) && !lines[1].contains("due"), "{page}");
    assert_eq!(lines.len(), 2, "{page}");
}
