//! Task requests: each on its asker's own subject, a human's one token longer, answered on the asker's reply inbox,
//! malformed ones refused; and the queue's entries, keyed by holder then task, in the order a daemon takes them up.

use super::*;
use crate::subject;

#[test]
fn a_request_goes_on_its_asker_s_own_subject_and_a_human_s_is_one_token_longer() {
    let change = TaskOp::Change { task: tid("sq-a"), change: TaskChange::Noted { note: "hi".into() } };
    let ant = TaskRequest::new(&Requester::Ant(p("dev-a")), change.clone());
    assert_eq!(ant.subject(), "ants.taskadm.dev-a");
    assert_eq!(ant.reply_subject(), "_INBOX.dev-a.taskadm");
    assert_eq!(ant.requester(), Requester::Ant(p("dev-a")));
    assert_eq!(ant.task(), Some(&tid("sq-a")));
    assert!(ant.check_subject("ants.taskadm.dev-a").is_ok());
    assert!(ant.check_subject("ants.taskadm.dev-b").is_err(), "another ant's");
    assert!(ant.check_subject("ants.taskadm.dev-a.person").is_err());
    let human = TaskRequest::new(&Requester::Human(p("alice")), change);
    assert_eq!(human.subject(), "ants.taskadm.alice.person");
    assert_eq!(human.reply_subject(), "_INBOX.alice.taskadm");
    assert!(human.check_subject("ants.taskadm.alice").is_err(), "a human asked for on an ant's subject is forged");
    let forged = TaskRequest { human: false, ..human.clone() };
    assert!(forged.check_subject("ants.taskadm.alice.person").is_err());
    assert!(!human.is_expired(human.requested_at) && human.is_expired(human.expires_at));
    let reply = TaskReply { request_id: human.id, by: p("alice"), outcome: TaskOutcome::Changed { task: tid("sq-a") } };
    assert!(reply.check_subject("_INBOX.alice.taskadm").is_ok() && reply.check_subject("_INBOX.bob.taskadm").is_err());
    assert_eq!(subject::ALL_TASKADM_REQUESTS, "ants.taskadm.*");
    assert_eq!(subject::ALL_HUMAN_TASKADM_REQUESTS, "ants.taskadm.*.person");
}

#[test]
fn malformed_requests_are_refused() {
    let by = Requester::Ant(p("dev-a"));
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: TaskDraft::new("x", 1) };
    assert_eq!(TaskRequest::new(&by, create.clone()).check_op(), Ok(()));
    let fenced = TaskRequest { fence: Some(3), ..TaskRequest::new(&by, create) };
    assert!(fenced.check_op().is_err());
    let created = TaskChange::Created { draft: TaskDraft::new("x", 1) };
    assert!(TaskRequest::new(&by, TaskOp::Change { task: tid("sq-a"), change: created }).check_op().is_err());
    let lost = TaskOp::Change { task: tid("sq-a"), change: TaskChange::AttemptLost };
    assert!(TaskRequest::new(&by, lost.clone()).check_op().is_err(), "a change of the attempt names its fence");
    assert_eq!(TaskRequest { fence: Some(3), ..TaskRequest::new(&by, lost) }.check_op(), Ok(()));
}

#[test]
fn what_is_due_is_keyed_by_holder_then_task_and_fired_waits_come_first_and_what_is_held_last() {
    let due = |task: &str, reason: DueReason, priority: u8, minute: u32| TaskDue {
        task: tid(task),
        holder: ant("dev-a"),
        reason,
        priority,
        created_at: at(minute),
        kind: Default::default(),
        area: None,
        thread: None,
        since: at(30),
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    let entry = due("sq-1rm.2", DueReason::Ready, 1, 1);
    assert_eq!(entry.key(), "dev-a.sq.1rm.2");
    assert_eq!(task_due_key(&p("backend"), &tid("sq-a")), "backend.sq.a");
    assert!(entry.check_key("dev-a.sq.1rm.2").is_ok() && entry.check_key("dev-b.sq.1rm.2").is_err());
    assert_eq!(subject::tasks_due(&p("dev-a")), "$KV.ants_task_queue.dev-a.>");
    let mut all = [
        due("sq-c", DueReason::Pool, 2, 1),
        due("sq-b", DueReason::Ready, 1, 5),
        due("sq-a", DueReason::Ready, 1, 2),
        due("sq-w", DueReason::WaitFired, 4, 9),
        due("sq-p", DueReason::Parked, 0, 1),
        due("sq-r", DueReason::Running, 0, 0),
    ];
    all.sort_by(due_order);
    let order: Vec<&str> = all.iter().map(|d| d.task.as_str()).collect();
    assert_eq!(order, ["sq-w", "sq-a", "sq-b", "sq-c", "sq-r", "sq-p"]);
    let held: Vec<&str> = all.iter().filter(|d| !d.is_due()).map(|d| d.task.as_str()).collect();
    assert_eq!(held, ["sq-r", "sq-p"], "running and parked are held, not due");
}

#[test]
fn blocker_intake_uses_only_the_ant_task_admin_subject_and_names_no_task_revision() {
    let mut request = TaskRequest::new(
        &Requester::Ant(p("dev-a")),
        TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: TaskDraft::new("x", 1) },
    );
    let op = serde_json::json!({
        "kind": "take_blocker_batch",
        "batch_id": "blocker-batch:dev-a:019a7d2c-0000-7000-8000-000000000001",
        "message_id": "019a7d2c-0000-7000-8000-000000000002",
    });
    request.op = serde_json::from_value(op.clone()).expect("blocker intake is a task-admin operation");
    assert_eq!(serde_json::to_value(&request.op).unwrap(), op);
    assert_eq!(request.task(), None);
    assert!(request.check_subject("ants.taskadm.dev-a").is_ok());
    assert!(request.check_subject("ants.taskadm.dev-b").is_err());
    assert!(request.check_op().is_ok());
    request.last = Some(1);
    assert!(request.check_op().is_err());
    request.last = None;
    request.fence = Some(1);
    assert!(request.check_op().is_err());
    request.fence = None;
    request.webhook = true;
    assert!(request.check_subject("ants.taskadm.dev-a").is_err());
    assert!(request.check_op().is_err());
    request.webhook = false;
    request.human = true;
    assert!(request.check_op().is_err());
}
