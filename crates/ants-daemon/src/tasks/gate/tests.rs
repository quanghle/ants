//! Tests of the turn's live-attempt lookup: latest queue entries rather than their history, attempt ownership and
//! fences, and transient read recovery that never opens a trail gate or spends a delivery attempt.

use std::cell::Cell;

use ants_proto::{Assignee, Requester, TaskChange, TaskDraft, TaskOp, TaskRequest, TaskState};
use ants_test_support::{NatsServer, user as p};

use super::*;
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::{applied, bus_with_board, create};
use crate::tasks::tests::connect;

async fn started() -> Option<(NatsServer, Stores, Asker, TaskId, ThreadId, u64)> {
    let server = NatsServer::start()?;
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let request =
        create(&Requester::Human(ants_test_support::human()), "Work under a trail", |draft: &mut TaskDraft| {
            draft.assignee = Some(Assignee::Ant { ant: p("dev-b") });
        });
    let (task, _) = applied(asker.ask(&request).await.unwrap());
    let thread = ThreadId::generate();
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: AttemptTrails::Required,
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change: start });
    let (_, fence) = applied(asker.ask(&request).await.unwrap());
    let stores = Stores::open(&js, None).await.unwrap();
    Some((server, stores, asker, task, thread, fence))
}

fn ordinary(lead: &UserId) -> Envelope {
    let digest = super::super::leads::Digest {
        notes: Vec::new(),
        items: vec![super::super::leads::Item {
            concern: super::super::leads::Concern::Held,
            task: "sq-a".parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        }],
    };
    Envelope::on_thread(super::super::leads::digest_thread(lead), lead.clone(), lead.clone(), digest.text())
        .woken_by(crate::provider::ANTS)
        .waking(digest.wake_id(lead))
}

#[tokio::test]
async fn a_digest_has_no_attempt_but_a_live_thread_keeps_ownership_fence_and_the_trail_gate() {
    let Some((_server, stores, asker, task, thread, fence)) = started().await else { return };
    let lead = p("dev-b");
    assert!(AttemptGate::of(Some(&stores), &lead, &ordinary(&lead)).await.unwrap().is_none());
    assert!(AttemptGate::on_thread(&stores, &p("dev-a"), &thread).await.unwrap().is_none());

    let message = Envelope::on_thread(thread.clone(), p("dev-a"), lead.clone(), "A person's answer");
    let gate = AttemptGate::of(Some(&stores), &lead, &message).await.unwrap().unwrap();
    assert_eq!((&gate.task, gate.fence, &gate.thread, &gate.ant), (&task, fence, &thread, &lead));
    assert!(gate.required);
    assert!(gate.refusal(true).await.unwrap().contains("requires a trail"));

    let wake = Envelope::on_thread(thread.clone(), lead.clone(), lead.clone(), "Start")
        .woken_by(crate::provider::ANTS)
        .waking(dispatch::start_wake_id(&task, fence));
    let named = AttemptGate::of(Some(&stores), &lead, &wake).await.unwrap().unwrap();
    assert_eq!((named.task.clone(), named.fence), (task.clone(), fence));
    let wrong = wake.clone().waking(dispatch::start_wake_id(&task, fence + 1));
    assert!(
        AttemptGate::of(Some(&stores), &lead, &wrong).await.unwrap_err().to_string().contains("attempt has changed")
    );
    assert!(
        AttemptGate::of(Some(&stores), &p("dev-a"), &wake)
            .await
            .unwrap_err()
            .to_string()
            .contains("attempt has changed")
    );

    let run = "run-1".parse().unwrap();
    let change = TaskChange::AttemptTrailRun { run };
    let mut request = TaskRequest::new(&Requester::Ant(lead.clone()), TaskOp::Change { task: task.clone(), change });
    request.fence = Some(fence);
    request.thread_id = Some(thread.clone());
    applied(asker.ask(&request).await.unwrap());
    assert!(gate.refusal(true).await.is_none(), "the linked run opens the same live gate");

    let change = TaskChange::WaitSet {
        wait: ants_proto::WaitSpec {
            review_target: None,
            kind: ants_proto::WaitKind::Time,
            on: None,
            deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
        },
    };
    let mut request = TaskRequest::new(&Requester::Ant(lead.clone()), TaskOp::Change { task: task.clone(), change });
    request.fence = Some(fence);
    request.thread_id = Some(thread.clone());
    applied(asker.ask(&request).await.unwrap());
    assert_eq!(AttemptGate::on_thread(&stores, &lead, &thread).await.unwrap().unwrap().fence, fence);

    let change = TaskChange::closed(ants_proto::Resolution::Done, "done", None);
    let mut request = TaskRequest::new(&Requester::Ant(lead.clone()), TaskOp::Change { task: task.clone(), change });
    request.fence = Some(fence);
    request.thread_id = Some(thread.clone());
    applied(asker.ask(&request).await.unwrap());
    assert_eq!(stores.last(&task).await.unwrap().unwrap().state, TaskState::Done);
    assert!(AttemptGate::on_thread(&stores, &lead, &thread).await.unwrap().is_none());
    assert!(gate.refusal(true).await.unwrap().contains("no longer live"));
    assert!(gate.refusal(false).await.is_none(), "publishing an ended turn still needs only its evidence");
    assert!(
        AttemptGate::of(Some(&stores), &lead, &wake).await.unwrap_err().to_string().contains("no longer live"),
        "a wake still cannot bind an ended attempt"
    );
}

#[tokio::test]
async fn the_gate_reads_the_latest_queue_entry_not_the_history_of_its_holder() {
    let Some((server, _stores, _asker, task, thread, fence)) = started().await else { return };
    let (client, js) = connect(&server).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let queue = &stores.queue;
    let mut entry = stores.due(&p("dev-b")).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    for n in 0..crate::hub::TASK_QUEUE_HISTORY {
        entry.since = chrono::Utc::now() - chrono::TimeDelta::seconds(n);
        queue.put(&entry.key(), serde_json::to_vec(&entry).unwrap()).await.unwrap();
    }
    assert_eq!(stores.due_checked(&p("dev-b")).await.unwrap().len(), 1);
    let before = crate::tasks::tests::received(&client);
    let gate = AttemptGate::on_thread(&stores, &p("dev-b"), &thread).await.unwrap().unwrap();
    assert_eq!((gate.task.clone(), gate.fence), (task, fence));
    let after = crate::tasks::tests::received(&client);
    let messages = after.0 - before.0;
    assert!((1..=4).contains(&messages), "{messages} messages read for one queue entry and one task");
    let history = queue.entries_after(&format!("{}.>", p("dev-b")), 0).await.unwrap();
    assert_eq!(history.len(), crate::hub::TASK_QUEUE_HISTORY as usize);
    let mut valid = entry;
    valid.thread = Some(ThreadId::generate());
    queue.put(&valid.key(), serde_json::to_vec(&valid).unwrap()).await.unwrap();
    assert!(AttemptGate::on_thread(&stores, &p("dev-b"), &thread).await.unwrap().is_none());
    assert!(AttemptGate::on_thread(&stores, &p("dev-b"), valid.thread.as_ref().unwrap()).await.is_err());
    queue.put(&valid.key(), b"not a queue entry".to_vec()).await.unwrap();
    let error = AttemptGate::on_thread(&stores, &p("dev-b"), &thread).await.unwrap_err();
    assert!(error.to_string().contains("unreadable queue records"), "{error:#}");
}

#[tokio::test]
async fn a_replacement_attempt_on_the_same_thread_recovers_after_its_stale_queue_entry_is_replaced() {
    let Some((_server, stores, asker, task, thread, old_fence)) = started().await else { return };
    let ant = p("dev-b");
    let mut old = stores.due(&ant).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    old.since = chrono::Utc::now() - chrono::TimeDelta::seconds(1);
    let mut lost = TaskRequest::new(
        &Requester::Ant(ant.clone()),
        TaskOp::Change { task: task.clone(), change: TaskChange::AttemptLost },
    );
    lost.fence = Some(old_fence);
    applied(asker.ask(&lost).await.unwrap());
    let start = TaskChange::AttemptStarted {
        ant: ant.clone(),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: AttemptTrails::Required,
        channel: None,
        focus_seq: None,
    };
    let (_, fresh_fence) = applied(
        asker
            .ask(&TaskRequest::new(&Requester::Ant(ant.clone()), TaskOp::Change { task: task.clone(), change: start }))
            .await
            .unwrap(),
    );
    let mut fresh = stores.due(&ant).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_ne!(old_fence, fresh_fence);
    assert_eq!(fresh.fence, Some(fresh_fence));
    fresh.since = old.since;
    stores.queue.put(&old.key(), serde_json::to_vec(&old).unwrap()).await.unwrap();
    let latest = stores.due_checked(&ant).await.unwrap();
    assert_eq!(latest[0].fence, Some(old_fence), "latest queue entry, not the history");
    let ordinary = Envelope::on_thread(thread.clone(), ant.clone(), ant.clone(), "new turn");
    let error = AttemptGate::of(Some(&stores), &ant, &ordinary).await.unwrap_err();
    assert!(error.to_string().contains("attempt has changed"), "{error:#}");
    let wake = ordinary.clone().woken_by(crate::provider::ANTS).waking(dispatch::start_wake_id(&task, fresh_fence));
    let named = AttemptGate::of(Some(&stores), &ant, &wake).await.unwrap().unwrap();
    assert_eq!(named.fence, fresh_fence, "a named wake checks the task log even while the queue is stale");
    stores.queue.put(&fresh.key(), serde_json::to_vec(&fresh).unwrap()).await.unwrap();
    let recovered = AttemptGate::of(Some(&stores), &ant, &ordinary).await.unwrap().unwrap();
    assert_eq!((recovered.task.clone(), recovered.fence), (task, fresh_fence));
    assert!(recovered.refusal(true).await.unwrap().contains("requires a trail"));
}

#[tokio::test]
async fn a_slow_lookup_is_retried_and_a_persistent_timeout_never_opens_the_gate() {
    let calls = Cell::new(0);
    let timeout = Duration::from_millis(2);
    let read = || {
        let n = calls.get() + 1;
        calls.set(n);
        async move {
            if n == 1 {
                std::future::pending::<()>().await;
            }
            Ok(n)
        }
    };
    assert_eq!(read_within(read, "reading the queue", timeout, READ_TRIES).await.unwrap(), 2);
    assert_eq!(calls.get(), 2);

    let calls = Cell::new(0);
    let read = || {
        calls.set(calls.get() + 1);
        std::future::pending::<Result<()>>()
    };
    let error = read_within(read, "reading the queue", timeout, READ_TRIES).await.unwrap_err();
    assert!(error.is::<ReadTimedOut>());
    assert_eq!(error.to_string(), "reading the queue took too long");
    assert_eq!(calls.get(), READ_TRIES);

    let calls = Cell::new(0);
    let read = || {
        calls.set(calls.get() + 1);
        async { Err::<(), _>(anyhow::anyhow!("invalid queue entry")) }
    };
    let error = read_within(read, "reading the queue", timeout, READ_TRIES).await.unwrap_err();
    assert!(!error.is::<ReadTimedOut>());
    assert_eq!(error.to_string(), "invalid queue entry");
    assert_eq!(calls.get(), 1, "a definitive failure is not retried");
}

#[tokio::test]
async fn transient_direct_kv_errors_are_retried_without_losing_their_cause() {
    for message in ["503", "429", "no answer reading"] {
        let calls = Cell::new(0);
        let read = || {
            let n = calls.get() + 1;
            calls.set(n);
            async move { if n == 1 { anyhow::bail!("{message}") } else { Ok(n) } }
        };
        assert_eq!(read_within(read, "reading the queue", READ_TIMEOUT, READ_TRIES).await.unwrap(), 2);
        assert_eq!(calls.get(), 2);

        let calls = Cell::new(0);
        let read = || {
            calls.set(calls.get() + 1);
            async { Err::<(), _>(anyhow::anyhow!("{message}")) }
        };
        let error = read_within(read, "reading the queue", READ_TIMEOUT, READ_TRIES).await.unwrap_err();
        assert_eq!(error.to_string(), message);
        assert!(super::super::transient(&error));
        assert_eq!(calls.get(), READ_TRIES);
    }
    for message in ["HTTP 503", "status: 429", "503 Service Unavailable", "503."] {
        assert!(super::super::transient(&anyhow::anyhow!("{message}")), "{message}");
    }
    for message in [
        "invalid queue entry for dev-503",
        "invalid queue entry for task-429",
        "dev_503",
        "invalid task sq-a.503",
        "invalid task sq-a.429",
    ] {
        assert!(!super::super::transient(&anyhow::anyhow!("{message}")), "{message}");
    }
}

#[test]
fn typed_task_timeouts_are_transient_even_with_context() {
    let timed_out = anyhow::Error::from(ReadTimedOut("reading the queue"));
    assert!(super::super::transient(&timed_out));
    let wrapped = timed_out.context("reading the ant's tasks");
    assert!(super::super::transient(&wrapped));
    assert!(!super::super::transient(&anyhow::anyhow!("reading the queue took too long: invalid entry")));
}
