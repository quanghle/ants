//! Tasks: whether the keeper in `ants signer` answers each ant's task changes.

use std::time::Duration;

use ants_daemon::config::Ant;
use ants_daemon::tasks::keeper;
use ants_proto::{Requester, TASKS_BUCKET, TaskChange, TaskOp, TaskOutcome, TaskRefusal, TaskRequest};

use super::server::{Unreached, connect};
use super::{Check, Setup};

/// Whether the keeper in `ants signer` answers each ant's task changes: asked as the ant, where its daemon connects,
/// to note on a task of a board no bus has, which the keeper refuses without writing anything (as no such board, or
/// no log when the bus keeps none). An ant without credentials, on an open server, asks no one: its daemon keeps the
/// log itself.
pub(super) async fn check_task_changes(ants: &[Ant], setup: &Setup, wait: Duration) -> Vec<Check> {
    futures::future::join_all(ants.iter().map(|ant| check_ant_task_changes(ant, setup, wait))).await
}

async fn check_ant_task_changes(ant: &Ant, setup: &Setup, wait: Duration) -> Check {
    let check = format!("ant {} task changes", ant.name);
    let Some(creds) = &ant.creds else {
        return Check::ok(check, "no credentials, so an open server: the daemon keeps the task log itself");
    };
    let url = ant.nats.as_deref().unwrap_or(&setup.nats);
    let client = match connect(url, Some(creds), &ant.name).await {
        Ok(client) => client,
        Err(Unreached::Refused(e) | Unreached::Unreachable(e) | Unreached::NoKey(e) | Unreached::Other(e)) => {
            return Check::skip(check, format!("not connected to {url} as {}: {e}", ant.name));
        }
    };
    let op = TaskOp::Change {
        task: "doctorprobe-none".parse().expect("a task id"),
        change: TaskChange::Noted { note: "ants doctor".to_owned() },
    };
    let probe = TaskRequest::new(&Requester::Ant(ant.name.clone()), op);
    match keeper::request_within(&client, &probe, wait).await {
        Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::NoLog })) => Check::warn(
            check,
            format!("ants signer answers, but the bus keeps no {TASKS_BUCKET}: task changes fail"),
            vec!["ants init".to_owned()],
        ),
        Ok(Some(TaskOutcome::Refused {
            refusal: refusal @ (TaskRefusal::Expired | TaskRefusal::Unreadable { .. } | TaskRefusal::Invalid { .. }),
        })) => Check::warn(check, format!("ants signer refuses the ant's task changes: {refusal}"), Vec::new()),
        Ok(Some(_)) => Check::ok(check, "ants signer answers task changes"),
        Ok(None) => Check::warn(
            check,
            format!("nothing answers its task changes within {}s: task changes fail", wait.as_secs()),
            vec![
                "ants signer on the machine holding the account key (scripts/install-units.sh --signer runs it as a \
                 service)"
                    .to_owned(),
            ],
        ),
        Err(e) => Check::skip(check, format!("asking as {}: {e:#}", ant.name)),
    }
}
