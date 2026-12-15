//! A silence limit survives cancellation during pool checkout, harness startup and a running turn.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Blocked {
    Capacity,
    Handshake,
    Prompt,
}

#[tokio::test]
async fn stall_cancel_when_the_pool_is_full() {
    crate::sync::boxed(|| check(Blocked::Capacity, false)).await;
}

#[tokio::test]
async fn stall_cancel_during_harness_initialization() {
    crate::sync::boxed(|| check(Blocked::Handshake, false)).await;
}

#[tokio::test]
async fn stall_cancel_when_a_silent_runner_ignores_stop() {
    crate::sync::boxed(|| check(Blocked::Prompt, false)).await;
}

#[tokio::test]
async fn stall_cancel_preserves_an_earlier_explicit_cancel() {
    crate::sync::boxed(|| check(Blocked::Prompt, true)).await;
}

async fn check(blocked: Blocked, explicit: bool) {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_cancel = Some(Duration::from_secs(2));
    let lead: UserId = "lead".parse().unwrap();
    let dev_b: UserId = "dev-b".parse().unwrap();
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let [mut to_lead, mut to_dev_b] = inboxes(&bus, &[lead, dev_b]).await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), if blocked == Blocked::Capacity { 1 } else { 2 }, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        if blocked == Blocked::Capacity {
            bus.send(&peer, "hold with progress").await;
            until("peer to take the sole slot", || log.locked().prompted == 1).await;
        } else {
            bus.send(&peer, "before").await;
            assert_eq!(next_reply(&mut to_human).await, (peer.clone(), "before".to_owned()));
        }
        log.locked().knobs.hang_init = blocked == Blocked::Handshake;
        bus.send_ant(&thread, "hold forever").await;
        match blocked {
            Blocked::Capacity => {}
            Blocked::Handshake => until("initialization to hang", || !log.locked().knobs.hang_init).await,
            Blocked::Prompt => until("the runner to start the silent prompt", || log.locked().prompted == 2).await,
        }
        if explicit {
            assert!(cancel(&bus, &thread).await);
        }
        bus.send_ant(&thread, "after").await;

        let reply = next_envelope(&mut to_dev_b).await;
        assert_eq!(reply.thread_id, thread);
        let end = if explicit {
            assert_eq!(reply.text, "[ants] The prompt was cancelled by human (ants cancel).");
            PromptEnd::Cancelled
        } else {
            assert_eq!(reply.text, "[ants] No progress for 2s; the prompt was cancelled.");
            let cap = next_envelope(&mut to_lead).await;
            assert_eq!(cap.thread_id, thread);
            assert!(cap.text.contains("No progress for 2s; needs a decision."), "{}", cap.text);
            PromptEnd::Capped
        };
        if blocked == Blocked::Capacity {
            assert_eq!((log.locked().starts, pool.live()), (1, 1));
            gate.add_permits(1);
            assert_eq!(next_reply(&mut to_human).await, (peer.clone(), "hold with progress".to_owned()));
        }
        assert_eq!(next_reply(&mut to_dev_b).await, (thread.clone(), "after".to_owned()));
        if blocked != Blocked::Capacity {
            bus.send(&peer, "again").await;
            assert_eq!(next_reply(&mut to_human).await, (peer, "again".to_owned()));
        }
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
            Blocked::Capacity => (2, 2),
            Blocked::Handshake => (3, 3),
            Blocked::Prompt => (3, 4),
        }
    );
}
