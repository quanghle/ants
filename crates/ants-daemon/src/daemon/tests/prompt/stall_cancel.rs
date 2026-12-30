//! Silence limits after pool admission, including when a steering message reaches a silent prompt.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Blocked {
    Handshake,
    Prompt,
}

/// What reaches the silent prompt before its limit.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Interrupt {
    None,
    Cancel,
    Steer,
}

#[tokio::test]
async fn a_prompt_waiting_for_pool_capacity_starts_its_stall_clock_at_admission() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    let report_after = Duration::from_secs(1);
    let cancel_after = Duration::from_secs(2);
    bus.limits.stall_report = Some(report_after);
    bus.limits.stall_cancel = Some(cancel_after);
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &thread)).await.unwrap();
    bus.client.flush().await.unwrap();
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&peer, "hold with progress").await;
        until("the peer to take the sole slot", || log.locked().prompted == 1).await;
        let (sent, seq) = bus.send(&thread, "hold forever").await;
        eventually_every(Duration::from_millis(10), WAIT, "the waiting prompt to be handled", async || {
            bus.marked(seq).await
        })
        .await;
        eventually_every(Duration::from_millis(10), WAIT, "the pool to report the capacity hold", async || {
            let listed = queue_with(&bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
            listed
                .messages
                .iter()
                .find(|m| m.id == sent.id)
                .is_some_and(|m| !m.running && m.harness_wait == Some(ants_proto::WakeCapacityHold::PoolAtCapacity))
        })
        .await;
        let mut wait = StatusUpdate::HarnessWait { message: sent.id, hold: None };
        while wait
            != (StatusUpdate::HarnessWait {
                message: sent.id,
                hold: Some(ants_proto::WakeCapacityHold::PoolAtCapacity),
            })
        {
            let msg = timeout(WAIT, statuses.next()).await.expect("no capacity status").unwrap();
            wait = serde_json::from_slice::<StatusEvent>(&msg.payload).unwrap().update;
        }
        assert_eq!(
            wait,
            StatusUpdate::HarnessWait { message: sent.id, hold: Some(ants_proto::WakeCapacityHold::PoolAtCapacity) }
        );
        let quiet = cancel_after + Duration::from_secs(1);
        assert!(timeout(quiet, to_human.next()).await.is_err(), "a prompt waiting for a slot cannot stall");
        assert_eq!(super::shown_silent(&bus.workload), None, "queued prompts are not marked silent");
        assert_eq!(log.locked().prompted, 1);

        let released = tokio::time::Instant::now();
        gate.add_permits(1);
        assert_eq!(next_reply(&mut to_human).await, (peer, "hold with progress".to_owned()));
        let report = next_envelope(&mut to_human).await;
        assert_eq!(report.thread_id, thread);
        assert_eq!(report.notice, Some(ants_proto::NoticeKind::Stalled));
        assert!(report.text.contains("no progress for 1s"), "{}", report.text);
        assert_eq!(super::shown_silent(&bus.workload).map(|silent| silent.thread), Some(thread.clone()));
        assert!(released.elapsed() >= report_after, "silence before admission counted toward the report");
        assert_eq!(log.locked().prompted, 2);
        let mut admitted = false;
        while !admitted {
            let msg = timeout(WAIT, statuses.next()).await.expect("no admission status").unwrap();
            admitted = serde_json::from_slice::<StatusEvent>(&msg.payload).unwrap().update
                == StatusUpdate::State { state: State::Working };
        }
        let listed = queue_with(&bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
        let running = listed.messages.iter().find(|m| m.id == sent.id).unwrap();
        assert!(running.running);
        assert_eq!(running.harness_wait, None);

        let reply = next_envelope(&mut to_human).await;
        assert_eq!(reply.thread_id, thread);
        assert_eq!(reply.text, "[ants] No progress for 2s; the prompt was cancelled.");
        assert_eq!(super::shown_silent(&bus.workload), None, "the stall cancel clears it");
        assert_eq!(ends_on(&bus, &thread, 1).await[0].1.how, PromptEnd::Capped);
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn explicit_cancellation_and_normal_completion_clear_a_reported_silence() {
    for explicit in [true, false] {
        let Some((mut bus, mut to_human)) = Bus::start().await else { return };
        bus.limits.stall_report = Some(Duration::from_secs(1));
        let (launch, log, gate) = fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
        let thread = ThreadId::generate();
        let stop = Arc::new(Semaphore::new(0));
        let check = async {
            bus.send(&thread, "hold forever").await;
            let report = next_envelope(&mut to_human).await;
            assert_eq!(report.thread_id, thread);
            assert_eq!(report.notice, Some(ants_proto::NoticeKind::Stalled));
            assert_eq!(super::shown_silent(&bus.workload).map(|silent| silent.thread), Some(thread.clone()));
            if explicit {
                assert!(cancel(&bus, &thread).await);
                let reply = next_envelope(&mut to_human).await;
                assert!(reply.text.contains("cancelled by human"), "{}", reply.text);
            } else {
                gate.add_permits(1);
                let reply = next_envelope(&mut to_human).await;
                assert!(reply.text.contains("made progress again") || reply.text.contains("ended"), "{}", reply.text);
                let (_, text) = next_reply(&mut to_human).await;
                assert!(text.ends_with("hold forever"), "{text}");
            }
            assert_eq!(super::shown_silent(&bus.workload), None);
            stop.add_permits(1);
        };
        timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
        assert_eq!(bus.unacked().await, 0);
        assert_eq!(log.locked().prompted, 1, "neither completion retries the prompt");
    }
}

#[tokio::test]
async fn a_scheduled_turn_with_no_harness_activity_is_reported_and_cut_on_its_thread() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_report = Some(Duration::from_secs(1));
    bus.limits.stall_cancel = Some(Duration::from_secs(2));
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let owner = ants_test_support::human();
    let firing = Envelope::new("web-audit".parse().unwrap(), bus.dev.clone(), "stall")
        .with_owner(Some(owner.clone()))
        .from_webhook();
    let seq = bus::publish_json(&bus.js, firing.subject(), &firing, None).await.unwrap();
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        let report = next_envelope(&mut to_human).await;
        assert_eq!((&report.thread_id, &report.to), (&firing.thread_id, &owner));
        assert!(report.text.contains("no progress for 1s"), "{}", report.text);
        assert!(report.escalation.is_some(), "a schedule is an ant-originated message");
        assert_eq!(log.locked().cancelled, 0);
        let cap = next_envelope(&mut to_human).await;
        assert_eq!((&cap.thread_id, &cap.to), (&firing.thread_id, &owner));
        assert!(cap.text.contains("No progress for 2s; needs a decision."), "{}", cap.text);
        let reply = next_envelope(&mut to_human).await;
        assert_eq!((reply.thread_id, reply.in_reply_to), (firing.thread_id.clone(), Some(firing.id)));
        assert_eq!(reply.text, "partial\n\n[ants] No progress for 2s; the prompt was cancelled.");
        assert_eq!(ends_on(&bus, &firing.thread_id, 1).await[0].1.how, PromptEnd::Capped);
        bus.until_acked(seq).await;
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn cancelled_prompts_are_not_retried_and_a_later_prompt_waits_for_capacity_before_resuming() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_cancel = Some(Duration::from_secs(1));
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        for text in ["stall first", "stall second"] {
            let (sent, seq) = bus.send(&thread, text).await;
            let reply = next_envelope(&mut to_human).await;
            assert_eq!((reply.thread_id.clone(), reply.in_reply_to), (thread.clone(), Some(sent.id)));
            assert!(reply.text.ends_with("[ants] No progress for 1s; the prompt was cancelled."), "{}", reply.text);
            bus.until_acked(seq).await;
            bus.until_unmarked(seq).await;
        }
        assert_eq!(log.locked().prompted, 2, "neither cancellation retried its own message");
        bus.send(&peer, "hold peer").await;
        until("the peer to take the only slot", || log.locked().prompted == 3).await;
        let (sent, seq) = bus.send(&thread, "after").await;
        eventually_every(Duration::from_millis(10), WAIT, "the follow-up to wait for capacity", async || {
            bus.marked(seq).await
        })
        .await;
        assert!(
            timeout(Duration::from_secs(2), to_human.next()).await.is_err(),
            "the wait before admission does not cancel or retry the follow-up"
        );
        assert_eq!(log.locked().prompted, 3);
        gate.add_permits(1);
        let (on, text) = next_reply(&mut to_human).await;
        assert_eq!(on, peer);
        assert!(text.starts_with("hold peer"), "{text}");
        let reply = next_envelope(&mut to_human).await;
        assert_eq!((reply.thread_id, reply.in_reply_to), (thread.clone(), Some(sent.id)));
        assert_eq!(reply.text, "s1: after");
        bus.until_acked(seq).await;
        let ends = ends_on(&bus, &thread, 3).await;
        assert_eq!(
            ends.iter().map(|(_, end)| end.how).collect::<Vec<_>>(),
            [PromptEnd::Capped, PromptEnd::Capped, PromptEnd::Replied]
        );
        assert_eq!(log.locked().loaded, ["s1"], "the follow-up resumed the stored session");
        assert_eq!(log.locked().starts, 3, "the cancelled harness was evicted, then resumed once");
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_steer_reaches_a_prompt_waiting_for_the_full_pool() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_report = Some(Duration::from_secs(1));
    let cancel_after = Duration::from_secs(2);
    bus.limits.stall_cancel = Some(cancel_after);
    let lead: UserId = "lead".parse().unwrap();
    let dev_b: UserId = "dev-b".parse().unwrap();
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let [mut to_lead, mut to_dev_b] = inboxes(&bus, &[lead, dev_b]).await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let (_trace, steered) = observe_retry("ants_daemon::daemon::queue", "a message steers the thread", None);
    let check = async {
        bus.send(&peer, "hold with progress").await;
        until("the peer to take the sole slot", || log.locked().prompted == 1).await;
        let (queued, seq) = bus.send_ant(&thread, "never dispatch this prompt").await;
        eventually_every(Duration::from_millis(10), WAIT, "the waiting prompt to be handled", async || {
            bus.marked(seq).await
        })
        .await;
        let quiet = cancel_after + Duration::from_secs(1);
        assert!(timeout(quiet, to_lead.next()).await.is_err(), "the full pool leaves the prompt waiting");
        let (steer, _) = bus.send_ant_steering(&thread, "after").await;
        timeout(WAIT, steered.notified()).await.expect("the steer to interrupt the waiting prompt");
        assert!(
            timeout(quiet, async {
                tokio::select! { _ = to_lead.next() => {}, _ = to_dev_b.next() => {} }
            })
            .await
            .is_err(),
            "the steered prompt still waits for capacity"
        );
        assert_eq!(log.locked().prompted, 1);

        gate.add_permits(1);
        assert_eq!(next_reply(&mut to_human).await, (peer, "hold with progress".to_owned()));
        let reply = next_envelope(&mut to_dev_b).await;
        assert_eq!(reply.thread_id, thread);
        assert_eq!(reply.in_reply_to, Some(queued.id));
        assert_eq!(reply.text, "[ants] dev-b interrupted the prompt to steer dev-a with a new message.");
        let (on, after) = next_reply(&mut to_dev_b).await;
        assert_eq!(on, thread);
        assert!(after.starts_with("[ants] dev-b interrupted the previous prompt"), "{after}");
        assert!(after.ends_with("\n\nafter"), "{after}");
        let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(id, end)| (id, end.how)).collect();
        assert_eq!(ends, [(queued.id, PromptEnd::Replied), (steer.id, PromptEnd::Replied)]);
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(bus.unacked().await, 0);
    assert_eq!(log.locked().prompted, 2, "only the peer and the steering message reached a harness");
}

#[tokio::test]
async fn stall_cancel_when_a_steer_reaches_a_prompt_during_harness_initialization() {
    crate::sync::boxed(|| check(Blocked::Handshake, Interrupt::Steer)).await;
}

#[tokio::test]
async fn stall_cancel_during_harness_initialization() {
    crate::sync::boxed(|| check(Blocked::Handshake, Interrupt::None)).await;
}

#[tokio::test]
async fn stall_cancel_when_a_silent_runner_ignores_stop() {
    crate::sync::boxed(|| check(Blocked::Prompt, Interrupt::None)).await;
}

#[tokio::test]
async fn stall_cancel_preserves_an_earlier_explicit_cancel() {
    crate::sync::boxed(|| check(Blocked::Prompt, Interrupt::Cancel)).await;
}

async fn check(blocked: Blocked, interrupt: Interrupt) {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_cancel = Some(Duration::from_secs(2));
    if interrupt == Interrupt::Steer {
        bus.limits.stall_report = Some(Duration::from_secs(1));
    }
    let lead: UserId = "lead".parse().unwrap();
    let dev_b: UserId = "dev-b".parse().unwrap();
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let [mut to_lead, mut to_dev_b] = inboxes(&bus, &[lead, dev_b]).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&peer, "before").await;
        assert_eq!(next_reply(&mut to_human).await, (peer.clone(), "before".to_owned()));
        log.locked().knobs.hang_init = blocked == Blocked::Handshake;
        bus.send_ant(&thread, "hold forever").await;
        match blocked {
            Blocked::Handshake => until("initialization to hang", || !log.locked().knobs.hang_init).await,
            Blocked::Prompt => until("the runner to start the silent prompt", || log.locked().prompted == 2).await,
        }
        if interrupt == Interrupt::Cancel {
            assert!(cancel(&bus, &thread).await);
        }
        if interrupt == Interrupt::Steer {
            // Send the steer while initialization is still pending.
            let report = next_envelope(&mut to_lead).await;
            assert!(report.text.contains("The prompt shows no progress for 1s"), "{}", report.text);
            bus.send_ant_steering(&thread, "after").await;
        } else {
            bus.send_ant(&thread, "after").await;
        }

        let reply = next_envelope(&mut to_dev_b).await;
        assert_eq!(reply.thread_id, thread);
        let end = if interrupt == Interrupt::Cancel {
            assert_eq!(reply.text, "[ants] The prompt was cancelled by human (ants cancel).");
            PromptEnd::Cancelled
        } else {
            assert_eq!(reply.text, "[ants] No progress for 2s; the prompt was cancelled.");
            let cap = next_envelope(&mut to_lead).await;
            assert_eq!(cap.thread_id, thread);
            assert!(cap.text.contains("No progress for 2s; needs a decision."), "{}", cap.text);
            PromptEnd::Capped
        };
        let (on, after) = next_reply(&mut to_dev_b).await;
        assert_eq!(on, thread);
        if interrupt == Interrupt::Steer {
            assert!(after.starts_with("[ants] dev-b interrupted the previous prompt"), "{after}");
            assert!(after.ends_with("\n\nafter"), "{after}");
        } else {
            assert_eq!(after, "after");
        }
        bus.send(&peer, "again").await;
        assert_eq!(next_reply(&mut to_human).await, (peer, "again".to_owned()));
        let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [end, PromptEnd::Replied]);
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(bus.unacked().await, 0);
    let log = log.locked();
    assert_eq!(
        (log.starts, log.prompted),
        match blocked {
            Blocked::Handshake => (3, 3),
            Blocked::Prompt => (3, 4),
        }
    );
}

/// A steer that already cut a running prompt keeps its end when the stall limit passes while the harness is still
/// ending the cut prompt (review of ants-up2).
#[tokio::test]
async fn a_steer_cutting_a_running_prompt_keeps_its_end_past_the_stall_limit() {
    crate::sync::boxed(|| async {
        let Some((mut bus, mut to_human)) = Bus::start().await else { return };
        bus.limits.stall_report = Some(Duration::from_secs(1));
        bus.limits.stall_cancel = Some(Duration::from_secs(2));
        let lead: UserId = "lead".parse().unwrap();
        let dev_b: UserId = "dev-b".parse().unwrap();
        bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
        let [mut to_lead, mut to_dev_b] = inboxes(&bus, &[lead, dev_b]).await;
        let (launch, log, gate) = fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
        let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
        let stop = Arc::new(Semaphore::new(0));
        let check = async {
            bus.send(&peer, "before").await;
            assert_eq!(next_reply(&mut to_human).await, (peer.clone(), "before".to_owned()));
            bus.send_ant(&thread, "hold forever").await;
            until("the runner to start the silent prompt", || log.locked().prompted == 2).await;
            let report = next_envelope(&mut to_lead).await;
            assert!(report.text.contains("The prompt shows no progress for 1s"), "{}", report.text);
            bus.send_ant_steering(&thread, "after").await;
            // The harness ends the cut prompt past the 2 s limit, well within its grace for a cancelled prompt.
            tokio::time::sleep(Duration::from_millis(1500)).await;
            gate.add_permits(1);
            let reply = next_envelope(&mut to_dev_b).await;
            assert!(
                reply.text.ends_with("[ants] dev-b interrupted the prompt to steer dev-a with a new message."),
                "{}",
                reply.text
            );
            assert!(!reply.text.contains("No progress"), "{}", reply.text);
            let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(_, end)| end.how).collect();
            assert_eq!(ends, [PromptEnd::Replied, PromptEnd::Replied]);
            stop.add_permits(1);
        };
        timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
        assert_eq!(bus.unacked().await, 0);
    })
    .await;
}
