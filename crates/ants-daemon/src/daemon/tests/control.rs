//! Cancels, restarts and clone snapshots asked of the running ant, and an assistant's cancel or withdrawal for its
//! human.

use super::*;

#[tokio::test]
async fn a_human_cancels_a_running_prompt_and_the_sender_gets_what_it_wrote() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus.send_from(dev_b.clone(), &t1, "stall").await;
    bus.send_from(dev_b.clone(), &t1, "after").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert!(!cancel(&bus, &ThreadId::generate()).await, "no prompt runs on another thread");
        until("the prompt to run", || log.locked().prompted == 1).await;
        assert!(cancel(&bus, &t1).await);
        let reply = next_envelope(&mut to_dev_b).await;
        assert_eq!(reply.text, "partial\n\n[ants] The prompt was cancelled by human (ants cancel).");
        assert_eq!(next_reply(&mut to_dev_b).await, (t1.clone(), "after".to_owned()), "the thread goes on");
        assert!(!cancel(&bus, &t1).await, "nothing left to cancel");
        assert!(timeout(Duration::from_millis(300), to_human.next()).await.is_err(), "no escalation");
        let ends: Vec<_> = ends_on(&bus, &t1, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Cancelled, PromptEnd::Replied]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(log.locked().prompted, 2, "not retried");
    assert_eq!(bus.unacked().await, 0);
}

/// A clone's snapshot of dev-a is read once dev-a is paused and the prompt it runs ended: each thread it has a session
/// of, with the thread's history, and how its harness starts.
#[tokio::test]
async fn a_clone_s_snapshot_waits_for_the_pause_and_the_prompt_running() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold one").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let dev = bus.dev.clone();
        let _served = bus.restarts.serve(&dev);
        until("the held prompt to run", || log.locked().prompted == 1).await;
        until("the daemon to hear clones", || bus.restarts.hears_clones(&dev)).await;
        let mut snapshot = std::pin::pin!(bus.restarts.snapshot(&dev, "dev-c".parse().unwrap()));
        assert!(timeout(Duration::from_millis(500), &mut snapshot).await.is_err(), "not before the pause");
        bus.pause.replace(&crate::pause::Pause::new(true));
        assert!(timeout(Duration::from_millis(500), &mut snapshot).await.is_err(), "not while the prompt runs");
        gate.add_permits(1);
        assert_eq!(next_reply(&mut to_human).await, (t1.clone(), "hold one".to_owned()));
        let snapshot = timeout(WAIT, snapshot).await.expect("read once the prompt ended").expect("served").unwrap();
        assert_eq!(snapshot.threads.iter().map(|copy| &copy.thread).collect::<Vec<_>>(), [&t1]);
        assert!(snapshot.threads[0].history.contains("hold one"), "{}", snapshot.threads[0].history);
        assert_eq!(snapshot.threads[0].stored.session.to_string(), "s1");
        assert!(snapshot.launch.is_some());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

/// Have the daemon restart dev-a's harnesses for alice once it serves the inbox.
async fn restart(bus: &Bus, now: bool) -> Restarted {
    let (dev, alice) = (bus.dev.clone(), "alice".parse::<UserId>().unwrap());
    let _served = bus.restarts.serve(&dev);
    eventually_every(Duration::from_millis(5), WAIT, "the daemon to listen for restarts", async || {
        bus.restarts.is_listening(&dev)
    })
    .await;
    timeout(WAIT, bus.restarts.restart(&dev, alice, now))
        .await
        .expect("the daemon heard no restart")
        .expect("dev-a is served")
}

#[tokio::test]
async fn a_restart_stops_idle_harnesses_and_working_ones_after_their_prompt() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "one").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // One thread after the other, so t2's session is s2.
        assert_eq!(next_reply(&mut to_human).await, (t1.clone(), "one".to_owned()));
        bus.send(&t2, "hold two").await;
        until("the held prompt to run", || log.locked().prompted == 2).await;
        until("the first message to be handled", || bus.workload.handling() == 1).await;
        assert_eq!(restart(&bus, false).await, Restarted { stopped: 1, after_prompt: 1, cancelled: 0 });
        gate.add_permits(1);
        assert_eq!(next_reply(&mut to_human).await, (t2.clone(), "hold two".to_owned()), "the working prompt ends");
        bus.send(&t2, "again").await;
        assert_eq!(next_reply(&mut to_human).await, (t2.clone(), "again".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.starts, log.cancelled), (3, 0), "a new harness, no prompt cancelled");
        assert_eq!(log.loaded, ["s2"], "it resumes the session");
    }
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_restart_now_cancels_the_running_prompt_and_the_sender_gets_what_it_wrote() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut to_human = bus.replies().await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "stall").await;
    bus.send_ant(&t1, "after").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        assert_eq!(restart(&bus, true).await, Restarted { stopped: 0, after_prompt: 1, cancelled: 1 });
        let reply = next_envelope(&mut to_human).await;
        let notice = "[ants] The prompt was cancelled by alice to restart dev-a's harnesses (ants ant restart --now).";
        assert_eq!(reply.text, format!("partial\n\n{notice}"));
        assert_eq!(next_reply(&mut to_human).await, (t1.clone(), "after".to_owned()), "the thread goes on");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.starts, log.cancelled, log.prompted), (2, 1, 2), "not retried, on a new harness");
        assert_eq!(log.loaded, ["s1"], "it resumes the session");
    }
    assert_eq!(bus.unacked().await, 0);
}

/// An assistant lists the queue, withdraws a queued message and cancels a prompt for its human on requests naming
/// it, the human told of each; the same requests from an ant the human's grant does not name go unanswered.
#[tokio::test]
async fn an_assistant_withdraws_and_cancels_for_its_human_and_no_other_ant_does() {
    use ants_proto::{AssistantRecord, CancelRequest, MessageMark};
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [alice, pa, pb] = ants(["alice", "pa", "pb"]);
    let device = crate::people::humans::TestDevice::default();
    bus.humans = Registry::with(ants_test_support::human(), &["alice"]).verifying_grants(Some(device.account()));
    bus.account = Some(device.account());
    let mut grant =
        ants_proto::AssistantGrant::new(alice.clone(), Some(pa.clone()), chrono::Utc::now(), device.jwt(&alice));
    grant.signature = device.sign(&grant.signed());
    bus.humans.put_record(&grant.key(), Some(&serde_json::to_vec(&grant).unwrap()));
    let devices = jetstream::kv::Config { bucket: ants_proto::DEVICES_BUCKET.to_owned(), ..Default::default() };
    let devices = bus.js.create_key_value(devices).await.unwrap();
    for ant in [&pa, &pb] {
        let record = AssistantRecord { jwt: device.assistant_jwt(ant, &alice) };
        devices.put(ants_proto::assistant_record_key(ant), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    }
    let mut to_alice = bus.client.subscribe(subject::inbox_of(&alice)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus.send_from(alice.clone(), &t1, "stall").await;
    let (b, _) = bus.send_from(alice.clone(), &t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let listing = QueueRequest::new(bus.dev.clone(), pa.clone()).for_human(alice.clone());
        let listed = timeout(WAIT, async {
            loop {
                let answer = queue_with(&bus, listing.clone()).await;
                if answer.messages.len() == 2 {
                    return answer;
                }
            }
        });
        let listed = listed.await.expect("both in hand");
        assert_eq!((listed.messages[1].id, listed.messages[1].running), (b.id, false));
        let quiet = Duration::from_millis(600);
        for by in [&pb, &pa] {
            let forged = CancelRequest::new(bus.dev.clone(), t1.clone(), by.clone()).withdrawing(b.id);
            assert_eq!(ask_cancel(&bus, &forged, quiet).await, None, "a withdrawal for none is not answered");
        }
        let forged = CancelRequest::new(bus.dev.clone(), t1.clone(), pb.clone()).for_human(alice.clone());
        assert_eq!(ask_cancel(&bus, &forged.clone().withdrawing(b.id), quiet).await, None, "pb is not alice's");
        assert_eq!(ask_cancel(&bus, &forged, quiet).await, None);
        assert_eq!(log.locked().cancelled, 0);

        let request = CancelRequest::new(bus.dev.clone(), t1.clone(), pa.clone()).for_human(alice.clone());
        let withdrawn = ask_cancel(&bus, &request.clone().withdrawing(b.id), WAIT).await.unwrap();
        assert!(withdrawn.cancelled);
        assert!(matches!(mark_of(&bus, &b).await, Some(MessageMark::Withdrawn { by, on_behalf_of: Some(human), .. })
                if by == pa && human == alice));
        let told = next_envelope(&mut to_alice).await;
        assert!(told.text.contains("pa, as the assistant of alice, withdrew message"), "{}", told.text);
        assert!(ask_cancel(&bus, &request, WAIT).await.unwrap().cancelled);
        let mut texts = Vec::new();
        for _ in 0..3 {
            texts.push(next_envelope(&mut to_alice).await.text);
        }
        texts.sort();
        assert_eq!(
            texts,
            [
                "[ants] Withdrawn by pa for alice before dev-a was prompted with it.".to_owned(),
                format!(
                    "[ants] pa, as the assistant of alice, cancelled the prompt of dev-a on thread {t1} for alice."
                ),
                "partial\n\n[ants] The prompt was cancelled by pa, the assistant of alice.".to_owned(),
            ]
        );
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let done = |log: &fake::Log| (log.cancelled, log.prompted);
    assert_eq!(done(&log.locked()), (1, 1), "b never reached the harness");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn restart_now_recovers_a_prompt_ignoring_cancel_during_reload() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    bus.send(&thread, "hold forever").await;

    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        until("the held prompt", || log.locked().prompted == 1).await;
        bus.send(&thread, "unanswered steer").await;
        until("the steer to reach the harness", || log.locked().steer_pending).await;
        stop.add_permits(1);
        until("reload to start draining", || stop.available_permits() == 0).await;
        assert_eq!(restart(&bus, true).await.cancelled, 1);
        assert!(next_envelope(&mut replies).await.text.contains("restart dev-a"));
    };
    timeout(WAIT, async {
        tokio::join!(bus.serve(&pool, &stop), check);
    })
    .await
    .unwrap();
    assert_eq!(pool.live(), 0);
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (thread, "unanswered steer".to_owned()));
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
    assert_eq!(log.locked().prompted, 2);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn cancel_bounds_a_silent_prompt_and_preserves_the_peer_session() {
    crate::sync::boxed(|| check_cancel(false)).await;
}

#[tokio::test]
async fn cancel_bounds_a_hung_handshake_before_the_prompt_starts() {
    crate::sync::boxed(|| check_cancel(true)).await;
}

async fn check_cancel(hang_init: bool) {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&peer, "before").await;
        assert_eq!(next_reply(&mut replies).await, (peer.clone(), "before".to_owned()));
        log.locked().knobs.hang_init = hang_init;
        bus.send(&thread, "hold forever").await;
        if hang_init {
            until("the handshake to hang", || !log.locked().knobs.hang_init).await;
        } else {
            until("the held prompt", || log.locked().prompted == 2).await;
        }
        bus.send_ant(&thread, "after").await;
        assert!(cancel(&bus, &thread).await);
        assert_eq!(next_envelope(&mut replies).await.text, "[ants] The prompt was cancelled by human (ants cancel).");
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), "after".to_owned()));
        bus.send(&peer, "again").await;
        assert_eq!(next_reply(&mut replies).await, (peer, "again".to_owned()));
        let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Cancelled, PromptEnd::Replied]);
        stop.add_permits(1);
    };
    timeout(WAIT, async {
        tokio::join!(bus.serve(&pool, &stop), check);
    })
    .await
    .unwrap();
    let log = log.locked();
    assert_eq!((log.starts, log.prompted), (3, if hang_init { 3 } else { 4 }));
}

#[tokio::test]
async fn cancel_bounds_a_prompt_waiting_for_pool_capacity() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let (thread, peer) = (ThreadId::generate(), ThreadId::generate());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&peer, "hold the only slot").await;
        until("the peer to hold the only harness", || log.locked().prompted == 1).await;
        bus.send(&thread, "cancel before startup").await;
        eventually_every(Duration::from_millis(10), WAIT, "the waiting prompt to accept cancel", async || {
            cancel(&bus, &thread).await
        })
        .await;
        gate.add_permits(1);
        bus.send_ant(&thread, "after").await;
        let mut seen = Vec::new();
        for _ in 0..3 {
            let reply = next_envelope(&mut replies).await;
            seen.push((reply.thread_id, reply.text));
        }
        let notice = "[ants] The prompt was cancelled by human (ants cancel).";
        assert!(seen.contains(&(thread.clone(), notice.to_owned())), "{seen:?}");
        assert!(seen.iter().any(|(id, text)| id == &peer && text.ends_with(": hold the only slot")), "{seen:?}");
        assert!(seen.iter().any(|(id, text)| id == &thread && text.ends_with(": after")), "{seen:?}");
        let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Cancelled, PromptEnd::Replied]);
        stop.add_permits(1);
    };
    timeout(WAIT, async {
        tokio::join!(bus.serve(&pool, &stop), check);
    })
    .await
    .unwrap();
    let log = log.locked();
    assert_eq!((log.starts, log.prompted), (2, 2));
}

#[cfg(unix)]
#[tokio::test]
async fn cancel_during_worktree_checkout_keeps_follow_up_out_of_the_partial_tree() {
    use crate::test_support::{commit, repo, run};

    let Some(repo) = repo("cancel-worktree-checkout") else { return };
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let root = repo.parent().unwrap();
    let home = root.join("home");
    let thread = ThreadId::generate();
    std::fs::write(repo.join(".gitattributes"), "sub/file filter=cancel-test\n").unwrap();
    run(&repo, &["add", ".gitattributes"]);
    commit(&repo, "add checkout filter");
    let branch = ants_proto::worker_branch(&bus.dev, &thread);
    run(&repo, &["branch", &branch]);
    let filter = root.join("smudge");
    std::fs::write(
        &filter,
        r#"root=$(dirname "$0")
touch "$root/checkout-started"
for i in $(seq 200); do
    if test -f "$root/checkout-release"; then
        exec cat
    fi
    sleep 0.05
done
exit 1
"#,
    )
    .unwrap();
    let command = format!("sh '{}'", filter.display().to_string().replace('\'', "'\\''"));
    run(&repo, &["config", "filter.cancel-test.smudge", &command]);
    run(&repo, &["config", "filter.cancel-test.required", "true"]);
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let path = home.join("worktrees").join(thread.as_str());
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 1, IDLE).with_worktrees(worktrees);
    let stop = Arc::new(Semaphore::new(0));

    bus.send(&thread, "cancel during checkout").await;
    let check = async {
        until("Git checkout to enter the filter", || root.join("checkout-started").exists()).await;
        assert!(path.join(".git").is_file() && !path.join("sub/file").is_file());
        assert!(cancel(&bus, &thread).await);
        bus.send_ant(&thread, "after").await;
        let reply = next_envelope(&mut replies).await;
        assert_eq!(reply.text, "[ants] The prompt was cancelled by human (ants cancel).");
        assert!(timeout(Duration::from_millis(250), replies.next()).await.is_err());
        assert_eq!(log.locked().starts, 0);
        std::fs::write(root.join("checkout-release"), "").unwrap();
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), "after".to_owned()));
        assert_eq!(std::fs::read_to_string(path.join("sub/file")).unwrap(), "one");
        assert!(!run(&repo, &["worktree", "list", "--porcelain"]).lines().any(|line| line.starts_with("locked")));
        let ends: Vec<_> = ends_on(&bus, &thread, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Cancelled, PromptEnd::Replied]);
        stop.add_permits(1);
    };
    timeout(WAIT, async {
        tokio::join!(bus.serve(&pool, &stop), check);
    })
    .await
    .unwrap();
    assert_eq!(log.locked().prompted, 1);
}

#[tokio::test]
async fn fast_cancel_interrupts_a_pending_tool_and_the_next_turn_can_send() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let entered = Arc::new(Semaphore::new(0));
    let signal = entered.clone();
    let outbox: crate::mcp::Outbox = Arc::new(move |message| {
        if message.text == "pending" {
            signal.add_permits(1);
            Box::pin(std::future::pending())
        } else {
            Box::pin(async { Ok(()) })
        }
    });
    let home = bus._server.dir().join("fast-cancel");
    std::fs::create_dir_all(&home).unwrap();
    let colony = crate::mcp::jetstream_colony(bus.js.clone());
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    bus.mcp = Some(Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap());
    let mcp = bus.mcp.as_ref().unwrap();
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let thread = ThreadId::generate();
    let stop = Arc::new(Semaphore::new(0));
    bus.send(&thread, "stall").await;
    let check = async {
        until("the first prompt to run", || log.locked().prompted == 1).await;
        let pending = crate::sync::boxed(|| {
            call_tool(mcp, &thread, "send_message", serde_json::json!({"to":"dev-b","text":"pending"}))
        });
        let cancel_running = async {
            entered.acquire().await.unwrap().forget();
            assert!(cancel(&bus, &thread).await);
            assert!(next_envelope(&mut replies).await.text.contains("cancelled by human"));
        };
        let (result, ()) = tokio::join!(pending, cancel_running);
        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert!(format!("{result:?}").contains("Prompt interrupted"));
        bus.send(&thread, "hold next turn").await;
        until("the next prompt to run", || log.locked().prompted == 2).await;
        let result = crate::sync::boxed(|| {
            call_tool(mcp, &thread, "send_message", serde_json::json!({"to":"dev-b","text":"next"}))
        })
        .await;
        assert_ne!(result.is_error, Some(true), "{result:?}");
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (thread, "hold next turn".to_owned()));
        stop.add_permits(1);
    };
    timeout(WAIT, async {
        tokio::join!(bus.serve(&pool, &stop), check);
    })
    .await
    .unwrap();
}
