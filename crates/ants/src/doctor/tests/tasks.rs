//! Tests of the doctor's task check: whether the keeper in `ants signer` answers each ant's task changes, and whether
//! the bus keeps the task log it writes.

use super::super::tasks::check_task_changes;
use super::*;

#[tokio::test]
async fn the_task_changes_check_tells_whether_the_keeper_answers() {
    let Some(server) = Server::start() else { return };
    let dev_a: UserId = "dev-a".parse().unwrap();
    let creds = server.creds_as(&dev_a, Role::Ant);
    let config = server.dir().join("config.toml");
    std::fs::write(
        &config,
        format!(
            "messenger = false\nharness = \"copilot\"\n[[ant]]\nname = \"dev-a\"\nworkdir = \".\"\ncreds = {creds:?}\n\
             [[ant]]\nname = \"dev-b\"\nworkdir = \".\"\n"
        ),
    )
    .unwrap();
    let loaded = config::load(&config).unwrap();
    let setup = setup(&server, None);
    let wait = ants_proto::TASKADM_REPEAT + Duration::from_millis(500);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let open = named(&checks, "ant dev-b task changes")[0];
    assert_eq!(open.status, Status::Ok, "{open}");
    let none = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(none.status, Status::Warn, "{none}");
    assert!(none.detail.starts_with("nothing answers its task changes"), "{none}");

    // The keeper answers with the signer's own credentials, telling a bus without the task log.
    let approver =
        crate::credentials::approver::Approver::connect_signer(&server.url, &server.dir().join("auth"), None, wait)
            .await
            .unwrap();
    let keeping = ants_daemon::tasks::keeper::serve(approver.client.clone(), approver.hub().clone(), None);
    let signer = tokio::spawn(keeping);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let unlogged = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(unlogged.status, Status::Warn, "{unlogged}");
    assert!(unlogged.detail.contains("keeps no ants_tasks"), "{unlogged}");

    let (human, js) = server.connect_as(&"alice".parse().unwrap(), Role::Human).await;
    js.create_stream(ants_daemon::hub::tasks_config()).await.unwrap();
    drop(human);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let answered = named(&checks, "ant dev-a task changes")[0];
    assert_eq!((answered.status, answered.detail.as_str()), (Status::Ok, "ants signer answers task changes"));
    signer.abort();
}
