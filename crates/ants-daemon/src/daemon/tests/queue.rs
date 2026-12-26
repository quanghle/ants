//! The inbox loop: threads running concurrently and each in order, the pause, progress acks, steers, a stop and the
//! queue's places.

use super::*;

#[tokio::test]
async fn threads_run_concurrently_and_each_stays_in_order() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "hold a").await;
    bus.send_ant(&t1, "b").await;
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t2.clone(), "c".to_owned()), "t2 does not wait for t1");
        assert_eq!(log.locked().answered, ["c"], "b waits for the message before it on t1");
        until("c to be done", || bus.workload.handling() == 1).await;
        assert_eq!(bus.workload.activity(), ants_proto::Activity::Working);
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        until("the inbox to go idle", || bus.workload.activity() == ants_proto::Activity::Idle).await;
        assert_eq!(bus.workload.harnesses(), 2, "a harness per thread stays live");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

/// A thread whose prompt runs with more messages waiting than the window holds leaves room for the other threads: the
/// window widens by its messages past the first two, so another thread's message starts on a free harness.
#[tokio::test]
async fn one_threads_backlog_does_not_keep_another_threads_message_in_the_stream() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "hold a").await;
    let backlog: Vec<String> = (1..=2 * IN_HAND).map(|n| format!("b{n}")).collect();
    for text in &backlog {
        bus.send_ant(&t1, text).await;
    }
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t2.clone(), "c".to_owned()), "c does not wait for t1's backlog");
        assert_eq!(log.locked().answered, ["c"], "t1's prompt still runs");
        gate.add_permits(1);
        let mut t1_order = vec![next_reply(&mut replies).await.1];
        for _ in &backlog {
            t1_order.push(next_reply(&mut replies).await.1);
        }
        let expected: Vec<_> = std::iter::once("hold a".to_owned()).chain(backlog.iter().cloned()).collect();
        assert_eq!(t1_order, expected, "t1 stays in order");
        eventually_every(Duration::from_millis(20), WAIT, "the window to narrow back", async || {
            bus.consumer().await.config.max_ack_pending == IN_HAND
        })
        .await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn inbox_steers_joining_one_prompt_leave_room_for_another_thread() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let (first, _) = bus.send(&t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let mut last = first.id;
        for (n, text) in ["b", "c", "d"].into_iter().enumerate() {
            let (sent, _) = bus.send(&t1, text).await;
            last = sent.id;
            until("the steer to join", || log.locked().steered.len() == n + 1).await;
        }
        let (waiting, _) = bus.send_ant(&t1, "waiting").await;
        eventually_every(
            Duration::from_millis(20),
            WAIT,
            "the inbox window to count joining and waiting",
            async || bus.consumer().await.config.max_ack_pending == IN_HAND + 3,
        )
        .await;
        assert_eq!(bus.consumer().await.num_ack_pending, 5, "one running, three joining and one waiting");
        assert_eq!(posts_consumer(&bus).await.config.max_ack_pending, IN_HAND, "inbox steers did not widen it");
        let (_, other_seq) = bus.send(&t2, "other").await;
        assert_eq!(next_reply(&mut replies).await, (t2.clone(), "other".to_owned()), "another harness is free");
        assert_eq!(log.locked().answered, ["other"], "the first prompt still runs");
        gate.add_permits(1);
        let mut got = Vec::new();
        for _ in 0..5 {
            got.push(next_envelope(&mut replies).await);
        }
        assert!(got.iter().any(|reply| reply.in_reply_to == Some(first.id) && reply.notice.is_some()));
        assert!(got.iter().any(|reply| reply.in_reply_to == Some(last) && reply.text.ends_with("\n\nd")));
        assert!(got.iter().any(|reply| reply.in_reply_to == Some(waiting.id) && reply.text.ends_with(": waiting")));
        bus.until_acked(other_seq).await;
        eventually_every(Duration::from_millis(20), WAIT, "the inbox window to narrow back", async || {
            bus.consumer().await.config.max_ack_pending == IN_HAND
        })
        .await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn channel_steers_joining_one_prompt_leave_room_for_another_thread() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (ops, mut replies) = bus.channel("ops", &["human", "dev-a"]).await;
    let root = ChannelPost::new(ops.clone(), ants_test_support::human(), "@dev-a a\nhold: a");
    bus.post(&root).await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the channel prompt to run", || log.locked().prompted == 1).await;
        let mut last = root.id;
        for (n, text) in ["@dev-a b", "@dev-a c", "@dev-a d"].into_iter().enumerate() {
            let sent = ChannelPost::on_thread(ops.clone(), root.thread_id.clone(), ants_test_support::human(), text);
            last = sent.id;
            bus.post(&sent).await;
            until("the channel steer to join", || log.locked().steered.len() == n + 1).await;
        }
        let posts = async || posts_consumer(&bus).await;
        eventually_every(Duration::from_millis(20), WAIT, "only the channel window to widen", async || {
            posts().await.config.max_ack_pending == IN_HAND + 2
        })
        .await;
        assert_eq!(posts().await.num_ack_pending, 4, "one running and three joining");
        assert_eq!(bus.consumer().await.config.max_ack_pending, IN_HAND, "inbox steers did not widen it");
        let other = ChannelPost::new(ops.clone(), ants_test_support::human(), "@dev-a other");
        let other_seq = bus.post(&other).await;
        let reply = next_post(&mut replies).await;
        assert_eq!((reply.thread_id, reply.in_reply_to), (other.thread_id.clone(), Some(other.id)));
        assert!(reply.text.contains("@dev-a other"), "{}", reply.text);
        assert_eq!(log.locked().answered.len(), 1, "the first prompt still runs");
        gate.add_permits(1);
        let reply = next_post(&mut replies).await;
        assert_eq!(reply.in_reply_to, Some(last), "only the last post gets the answer");
        assert!(reply.text.contains("@dev-a d"), "{}", reply.text);
        bus.until_posts_acked(other_seq).await;
        eventually_every(Duration::from_millis(20), WAIT, "the channel window to narrow back", async || {
            posts().await.config.max_ack_pending == IN_HAND
        })
        .await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(posts_consumer(&bus).await.num_ack_pending, 0);
}

async fn posts_consumer(bus: &Bus) -> jetstream::consumer::Info {
    bus.stream.consumer_info(ants_proto::chan_consumer(&bus.dev)).await.unwrap()
}

#[tokio::test]
async fn joining_and_waiting_messages_share_the_window_head_but_widen_their_own_consumers() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (ops, _) = bus.channel("ops", &["human", "dev-a"]).await;
    let held = ThreadId::generate();
    bus.send(&held, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the inbox prompt to start", || log.locked().prompted == 1).await;
        let post = |text: &str, queue| ChannelPost {
            queue,
            ..ChannelPost::on_thread(ops.clone(), held.clone(), ants_test_support::human(), format!("@dev-a {text}"))
        };
        bus.post(&post("first joining", false)).await;
        until("the first post to join", || log.locked().steered.len() == 1).await;
        assert_eq!(window_widths(&bus).await, (IN_HAND, IN_HAND), "the running and first joined message fill the head");

        bus.send(&held, "second joining").await;
        until("the second message to join", || log.locked().steered.len() == 2).await;
        eventually_window(&bus, IN_HAND + 1, IN_HAND).await;
        bus.post(&post("waiting post", true)).await;
        eventually_window(&bus, IN_HAND + 1, IN_HAND + 1).await;
        let queued = Envelope {
            queue: true,
            ..Envelope::on_thread(held.clone(), ants_test_support::human(), bus.dev.clone(), "waiting inbox")
        };
        let waiting_inbox = bus::publish_json(&bus.js, queued.subject(), &queued, None).await.unwrap();
        eventually_window(&bus, IN_HAND + 2, IN_HAND + 1).await;
        let waiting_post = bus.post(&post("another waiting post", true)).await;
        eventually_window(&bus, IN_HAND + 2, IN_HAND + 2).await;
        gate.add_permits(1);
        bus.until_acked(waiting_inbox).await;
        bus.until_posts_acked(waiting_post).await;
        eventually_window(&bus, IN_HAND, IN_HAND).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn window_caps_each_consumer_at_over_at_most() {
    let Some((bus, _)) = Bus::start().await else { return };
    let stream = bus.js.get_stream_no_info(ants_proto::STREAM).await.unwrap();
    let window = Window::new(stream, bus.dev.clone(), ACK_WAIT, IN_HAND);
    let _messages = window.open(true).await.unwrap();
    let over = super::super::window::OVER_AT_MOST;
    let cap = i64::try_from(over).unwrap() + IN_HAND;
    window.fit(super::super::window::Over { inbox: over + 1, posts: over + 2 }).unwrap().await;
    assert_eq!(window_widths(&bus).await, (cap, cap));
    window.fit(super::super::window::Over::default()).unwrap().await;
    assert_eq!(window_widths(&bus).await, (IN_HAND, IN_HAND));
}

async fn window_widths(bus: &Bus) -> (i64, i64) {
    (bus.consumer().await.config.max_ack_pending, posts_consumer(bus).await.config.max_ack_pending)
}

async fn eventually_window(bus: &Bus, inbox: i64, posts: i64) {
    eventually_every(Duration::from_millis(20), WAIT, "the consumer windows to fit the messages in hand", async || {
        window_widths(bus).await == (inbox, posts)
    })
    .await;
}

#[tokio::test]
async fn a_paused_ant_keeps_its_messages_queued_and_takes_no_prompt_until_resumed() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    bus.pause = crate::pause::Pause::new(true);
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let resume = || bus.pause.replace(&crate::pause::Pause::new(false));
    let pause = || bus.pause.replace(&crate::pause::Pause::new(true));
    let check = async {
        until("the colony to show the pause", || bus.workload.paused().is_some()).await;
        tokio::time::sleep(QUIET).await;
        assert_eq!(log.locked().prompted, 0, "paused from the start");
        let name = ants_proto::inbox_consumer(&bus.dev);
        let consumer = bus.stream.get_consumer::<jetstream::consumer::pull::Config>(&name).await;
        assert!(consumer.is_err(), "nothing pulled while paused");

        resume();
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "a".to_owned()));
        assert_eq!(bus.workload.paused(), None);
        bus.send(&t1, "hold b").await;
        until("b to start", || log.locked().prompted == 2).await;
        bus.send_ant(&t1, "c").await;
        eventually_every(Duration::from_millis(20), WAIT, "c never came in hand", async || {
            bus.consumer().await.num_ack_pending >= 2
        })
        .await;
        pause();
        until("the colony to show the pause", || bus.workload.paused().is_some()).await;
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold b".to_owned()), "a running prompt finishes");
        // Its ack comes after its reply.
        eventually_every(Duration::from_millis(20), WAIT, "b is not acked", async || {
            bus.consumer().await.num_ack_pending == 1
        })
        .await;
        bus.send(&t2, "d").await;
        tokio::time::sleep(QUIET).await;
        assert_eq!(log.locked().prompted, 2, "neither the message in hand nor a new one starts");
        let consumer = bus.consumer().await;
        assert_eq!((consumer.num_pending, consumer.num_ack_pending), (1, 1), "d queued, c in hand: {consumer:?}");

        resume();
        let mut rest = [next_reply(&mut replies).await, next_reply(&mut replies).await];
        rest.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(rest, [(t1.clone(), "c".to_owned()), (t2.clone(), "d".to_owned())]);
        assert_eq!(log.locked().starts, 2, "a harness per thread, none restarted");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn messages_waiting_on_their_thread_hear_where_they_stand() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, _, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &t1)).await.unwrap();
    bus.client.flush().await.unwrap();
    bus.send(&t1, "hold a").await;
    let (b, _) = bus.send_ant(&t1, "b").await;
    let (c, _) = bus.send_ant(&t1, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut queued = Vec::new();
        while queued.len() < 5 {
            let msg = timeout(WAIT, statuses.next()).await.expect("no status").unwrap();
            let event: StatusEvent = serde_json::from_slice(&msg.payload).unwrap();
            if let StatusUpdate::Queued { message, ahead } = event.update {
                queued.push((message, ahead));
            }
            if queued.len() == 2 {
                gate.add_permits(1);
            }
        }
        // As they arrive, then as the queue moves: b's turn comes, c waits behind it, then c's turn comes.
        assert_eq!(queued, [(b.id, 1), (c.id, 2), (b.id, 0), (c.id, 1), (c.id, 0)]);
        for _ in 0..3 {
            next_reply(&mut replies).await;
        }
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn inbox_consumers_from_before_sender_subjects_get_the_new_filter() {
    let Some((bus, _)) = Bus::start().await else { return };
    let name = ants_proto::inbox_consumer(&bus.dev);
    let old = jetstream::consumer::pull::Config {
        durable_name: Some(name.clone()),
        filter_subject: format!("ants.inbox.{}", bus.dev),
        ..Default::default()
    };
    bus.stream.create_consumer(old).await.unwrap();
    let stream = bus::open_stream(&bus.js, &bus.dev).await.unwrap();
    drop(bus::inbox_consumer(&stream, &bus.dev, ACK_WAIT, MAX_DELIVER, 4).await.unwrap());
    let mut consumer: PullConsumer = bus.stream.get_consumer(&name).await.unwrap();
    assert_eq!(consumer.info().await.unwrap().config.filter_subject, subject::inbox_of(&bus.dev));
}

#[tokio::test]
async fn ctrl_c_finishes_prompts_in_flight_and_a_restart_resumes() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let store = SessionStore::memory();
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold a").await;
    bus.send_ant(&t1, "b").await;

    let pool = Pool::new(launch.clone(), store.clone(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let stop_mid_prompt = async {
        until("the prompt to start", || log.locked().starts == 1).await;
        ctrl_c.add_permits(1);
        gate.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), stop_mid_prompt);
    pool.shutdown().await;
    assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
    assert_eq!(log.locked().answered, ["hold a"], "b was handed back, not prompted");

    let pool = Pool::new(launch, store, 2, IDLE);
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().loaded, ["s1"], "the restarted daemon resumed the thread's session");
    assert_eq!(bus.unacked().await, 0);
}

/// A keeper too slow to answer the stop note's read: from the first stop the inbox takes no message, and a second stop
/// ends the daemon, the note still being left given only a short grace (`LEAVE_FORCED`).
#[tokio::test]
async fn while_a_slow_stop_note_is_left_no_message_is_taken_and_a_second_stop_is_heard() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "a").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let leaving = std::sync::atomic::AtomicBool::new(false);
    let leave = async {
        leaving.store(true, std::sync::atomic::Ordering::Relaxed);
        std::future::pending::<()>().await;
    };
    let stop_while_leaving = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "a".to_owned()));
        ctrl_c.add_permits(1);
        until("the stop note to be left", || leaving.load(std::sync::atomic::Ordering::Relaxed)).await;
        bus.send(&t2, "b").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(log.locked().answered, ["a"], "b is not taken once the stop began");
        ctrl_c.add_permits(1);
    };
    let served = async {
        let serving = bus.serve_leaving(&pool, &ctrl_c, PROGRESS_EVERY, ACK_WAIT, leave);
        Box::pin(tokio::time::timeout(WAIT, serving)).await.expect("the second stop is heard while the note is left");
    };
    tokio::join!(served, stop_while_leaving);
    assert_eq!(log.locked().answered, ["a"]);
}

#[tokio::test]
async fn progress_acks_keep_messages_in_hand_past_the_ack_wait() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (progress_every, ack_wait) = (Duration::from_millis(200), ack_wait(Duration::from_millis(200)));
    // A consumer left by a daemon configured with a longer ack wait takes the new one.
    let stream = bus::open_stream(&bus.js, &bus.dev).await.unwrap();
    drop(bus::inbox_consumer(&stream, &bus.dev, ack_wait * 100, MAX_DELIVER, 4).await.unwrap());
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold a").await;
    bus.send_ant(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to start", || log.locked().starts == 1).await;
        assert_eq!(bus.consumer().await.config.ack_wait, ack_wait);
        eventually_every(Duration::from_millis(20), WAIT, "both messages in hand", async || {
            bus.consumer().await.num_ack_pending >= 2
        })
        .await;
        // The ack wait passing without a redelivery is what the test is about: the progress acks keep both in hand.
        tokio::time::sleep(ack_wait * 4).await;
        let consumer = bus.consumer().await;
        assert_eq!((consumer.num_redelivered, consumer.num_ack_pending), (0, 2), "neither message came back");
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_redelivery_of_a_message_in_hand_is_not_prompted_again() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold a").await;
    bus.send_ant(&t1, "b").await;

    // Progress acks lost, as on a silent link: both messages come back while still in hand.
    let ack_wait = Duration::from_millis(300);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to start", || log.locked().starts == 1).await;
        eventually_every(Duration::from_millis(20), WAIT, "no redelivery", async || {
            bus.consumer().await.num_redelivered >= 2
        })
        .await;
        gate.add_permits(10);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        assert!(timeout(ack_wait * 3, replies.next()).await.is_err(), "no duplicate reply");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, Duration::from_secs(3600), ack_wait), check);
    assert_eq!(log.locked().answered, ["hold a", "b"]);
    assert_eq!(bus.unacked().await, 0, "acks of the first delivery count");
}

#[tokio::test]
async fn a_human_reply_automatically_steers_a_running_prompt_ahead_of_the_queue_in_the_same_session() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "stall").await;
    let (queued, _) = bus.send_ant(&t1, "queued").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let (sent, _) = bus.send(&t1, "go left").await;
        let reply = next_envelope(&mut replies).await;
        assert_eq!(reply.text, "partial\n\n[ants] human interrupted the prompt to steer dev-a with a new message.");
        let steered = next_envelope(&mut replies).await;
        let note = "[ants] human interrupted the previous prompt on this thread with this message; tool calls it had \
                    in flight were cancelled, so check what they left before repeating any.";
        assert_eq!(steered.text, format!("s1: {note}\n\ngo left"), "the same session takes the steer first");
        assert_eq!(steered.in_reply_to, Some(sent.id));
        let reply = next_envelope(&mut replies).await;
        assert_eq!((reply.in_reply_to, reply.text.as_str()), (Some(queued.id), "s1: queued"), "the queue waits");
        assert!(timeout(Duration::from_millis(300), replies.next()).await.is_err(), "no escalation");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.cancelled, log.prompted, log.new_sessions), (1, 3, 1), "not retried");
        assert!(log.loaded.is_empty(), "the session goes on without a load");
    }
    assert_eq!(bus.unacked().await, 0);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "no dead letter");
}

/// A human's message whose reply is stored, its ack lost, comes again while another prompt runs on its thread, as
/// after the hub was out of reach past the ack wait: it is acked on its turn, and the prompt goes on.
#[tokio::test]
async fn a_message_answered_before_interrupts_no_prompt_when_it_comes_again() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send_ant(&t1, "hold b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let answered = Envelope::on_thread(t1.clone(), ants_test_support::human(), bus.dev.clone(), "a");
        let reply = answered.reply(bus.dev.clone(), "s1: a", Role::Human).unwrap();
        bus.marks.answered.add(&answered, &Reply::Message(Box::new(reply))).await.unwrap();
        let seq = bus::publish_json(&bus.js, answered.subject(), &answered, None).await.unwrap();
        // Behind the prompt, it is acked only after it.
        eventually_every(Duration::from_millis(20), WAIT, "the message never came in hand", async || {
            bus.consumer().await.num_ack_pending >= 2
        })
        .await;
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold b".to_owned()), "the prompt ran to its end");
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
    let log = log.locked();
    assert_eq!((log.cancelled, log.prompted), (0, 1), "neither interrupted nor prompted again");
}

#[tokio::test]
async fn messages_join_a_prompt_whose_harness_takes_steers_and_the_last_gets_the_answer() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let (b, _) = bus.send(&t1, "b").await;
        until("b to join", || log.locked().steered.len() == 1).await;
        let (c, _) = bus.send(&t1, "c").await;
        until("c to join", || log.locked().steered.len() == 2).await;
        gate.add_permits(1);
        let mut got =
            [next_envelope(&mut replies).await, next_envelope(&mut replies).await, next_envelope(&mut replies).await];
        got.sort_by_key(|reply| [a.id, b.id, c.id].iter().position(|id| reply.in_reply_to == Some(*id)));
        let notice = |by: Uuid| {
            format!(
                "[ants] human steered the prompt answering this message with message {by}; the answer goes in reply to it."
            )
        };
        assert_eq!((got[0].in_reply_to, got[0].text.clone()), (Some(a.id), notice(b.id)));
        assert_eq!(got[0].notice, Some(ants_proto::NoticeKind::Steered));
        assert_eq!((got[1].in_reply_to, got[1].text.clone()), (Some(b.id), notice(c.id)));
        let joined = "[ants] human sent this message while the prompt ran, to steer it. The final answer goes in reply \
                      to this message, so it answers this message together with what came before it.";
        assert_eq!(got[2].in_reply_to, Some(c.id));
        assert_eq!(got[2].text, format!("s1: hold a\n+ {joined}\n\nb\n+ {joined}\n\nc"));
        assert_eq!(got[2].notice, None);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.prompted, log.cancelled), (1, 0), "one prompt took all three");
    }
    assert_eq!(bus.unacked().await, 0);
}

/// A human message joining the prompt of the ant's own wake takes the answer, but the turn's end it reports is the
/// wake's: its id and the time the wake's turn began, so the task's turn-end rule reads it as the wake's turn.
#[tokio::test]
async fn a_message_joining_a_wake_s_prompt_ends_the_turn_the_wake_began() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (events, mut heard) = crate::tasks::attempts::Events::channel();
    bus.attempts = events;
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let wake = Envelope::on_thread(t1.clone(), bus.dev.clone(), bus.dev.clone(), "hold the review")
        .woken_by(crate::provider::ANTS)
        .waking("review-wake");
    bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the wake's prompt to run", || log.locked().prompted == 1).await;
        let joined_at = std::time::SystemTime::now();
        let (b, _) = bus.send(&t1, "b").await;
        until("b to join", || log.locked().steered.len() == 1).await;
        gate.add_permits(1);
        let answer = loop {
            let reply = next_envelope(&mut replies).await;
            if reply.in_reply_to == Some(b.id) {
                break reply;
            }
        };
        assert!(answer.text.ends_with("\n\nb"), "b took the answer: {}", answer.text);
        let (started, wake_id) = loop {
            let event = heard.recv().await.expect("the attempts' events");
            if let crate::tasks::attempts::Event::TurnEnded { started, wake, .. } = event {
                break (started, wake);
            }
        };
        assert_eq!(wake_id.as_deref(), Some("review-wake"), "the wake that began the turn");
        assert!(started < joined_at, "the turn began with the wake, before b joined");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 1, "one prompt took both");
}

#[tokio::test]
async fn a_steer_the_harness_refuses_waits_for_the_prompt_and_runs_next() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let (b, _) = bus.send(&t1, "refused").await;
        bus.until_in_hand(2).await;
        tokio::time::sleep(QUIET).await;
        gate.add_permits(1);
        let first = next_envelope(&mut replies).await;
        assert_eq!((first.in_reply_to, first.text), (Some(a.id), "s1: hold a".to_owned()));
        let next = next_envelope(&mut replies).await;
        assert_eq!((next.in_reply_to, next.text), (Some(b.id), "s1: refused".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.prompted, log.cancelled, log.steered.len()), (2, 0, 0));
    }
    assert_eq!(bus.unacked().await, 0);
}

/// An ant's message narrowed to its own tool rules does not join a prompt running under the ant's full rules: it waits
/// for the prompt and runs next, narrowed.
#[tokio::test]
async fn a_narrowed_message_does_not_join_a_prompt_running_unnarrowed() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch.with_policy(PermissionPolicy::allow_all()), SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let narrowed = Envelope::on_thread(t1.clone(), "dev-b".parse().unwrap(), bus.dev.clone(), "ask send")
            .with_allow(Some(vec!["read:*".to_owned()]));
        bus::publish_json(&bus.js, narrowed.subject(), &narrowed, None).await.unwrap();
        bus.until_in_hand(2).await;
        tokio::time::sleep(QUIET).await;
        assert!(log.locked().steered.is_empty(), "it does not join");
        gate.add_permits(1);
        let first = next_envelope(&mut replies).await;
        assert_eq!((first.in_reply_to, first.text), (Some(a.id), "s1: hold a".to_owned()));
        let next = next_envelope(&mut replies).await;
        assert_eq!(next.in_reply_to, Some(narrowed.id));
        assert!(next.text.ends_with("asked send: reject"), "under its own rules: {}", next.text);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    {
        let log = log.locked();
        assert_eq!((log.prompted, log.cancelled, log.steered.len()), (2, 0, 0));
    }
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_with_no_prompt_running_or_an_ants_reply_waits_its_turn() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let t1 = ThreadId::generate();
    bus.send(&t1, "idle").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut to_human).await, (t1.clone(), "idle".to_owned()), "an ordinary prompt");
        bus.send(&t1, "stall").await;
        until("the prompt to run", || log.locked().prompted == 2).await;
        let reply = Envelope {
            in_reply_to: Some(Uuid::new_v4()),
            ..Envelope::on_thread(t1.clone(), dev_b.clone(), bus.dev.clone(), "an answer")
        };
        bus::publish_json(&bus.js, reply.subject(), &reply, None).await.unwrap();
        bus.until_in_hand(2).await;
        tokio::time::sleep(QUIET).await;
        assert_eq!(log.locked().cancelled, 0, "an ant's reply does not steer");
        assert!(cancel(&bus, &t1).await);
        let reply = next_envelope(&mut to_human).await;
        assert_eq!(reply.text, "partial\n\n[ants] The prompt was cancelled by human (ants cancel).");
        until("the reply to be prompted", || log.locked().answered.iter().any(|text| text.ends_with("an answer")))
            .await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn an_ants_new_message_steers_a_running_prompt_as_a_humans_does() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus.send(&t1, "stall").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let (sent, _) = bus.send_from(dev_b.clone(), &t1, "go right").await;
        let reply = next_envelope(&mut to_human).await;
        assert_eq!(reply.text, "partial\n\n[ants] dev-b interrupted the prompt to steer dev-a with a new message.");
        let steered = next_envelope(&mut to_dev_b).await;
        assert_eq!(steered.in_reply_to, Some(sent.id));
        assert!(steered.text.starts_with("s1: [ants] dev-b interrupted the previous prompt"), "{}", steered.text);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_forge_notice_a_joining_message_took_the_answer_from_gets_no_notice_to_the_keeper() {
    use ants_proto::{NoReplyWhy, TimelineEntry};

    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let keeper = UserId::keeper();
    let mut to_keeper = bus.client.subscribe(subject::inbox_of(&keeper)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus::ensure_owners(&bus.js).await.unwrap();
    crate::records::owners::record(&bus.js, None, &t1, &bus.dev, &ants_test_support::human()).await.unwrap();
    let (notice, _) = bus.send_from(keeper.clone(), &t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let (b, _) = bus.send(&t1, "b").await;
        until("b to join", || log.locked().steered.len() == 1).await;
        gate.add_permits(1);
        let answer = next_envelope(&mut replies).await;
        assert_eq!(answer.in_reply_to, Some(b.id), "the joining message gets the answer");
        let (message, entry) = no_reply_on(&bus, &t1).await;
        assert_eq!(message, notice.id);
        assert!(matches!(entry, TimelineEntry::NoReply { why: NoReplyWhy::Steered, .. }), "{entry:?}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(timeout(Duration::from_millis(200), to_keeper.next()).await.is_err(), "nothing goes to the keeper");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_forge_notice_joining_a_task_wake_posts_once_to_its_channel_and_notifies_a_human_mention() {
    use ants_proto::{NoReplyWhy, TimelineEntry};

    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (ops, mut posts) = bus.channel("ops", &["dev-a", "human"]).await;
    let (task, thread, fence) = super::handling::task_channel_attempt(&bus, Some(&ops)).await;
    let keeper = UserId::keeper();
    let mut to_keeper = bus.client.subscribe(subject::inbox_of(&keeper)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let wake = Envelope::on_thread(thread.clone(), bus.dev.clone(), bus.dev.clone(), "hold: task wake")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, fence));
    let wake_seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the task wake prompt to run", || log.locked().prompted == 1).await;
        let (_, seq) = bus.send_from(keeper, &thread, "@human the pull merged").await;
        until("the forge notice to join", || log.locked().steered.len() == 1).await;
        assert!(log.locked().steered[0].contains(&crate::channel::task_note(&ops, &thread)));
        assert!(log.locked().steered[0].contains("The final answer is posted to #ops on this thread"));
        assert!(!log.locked().steered[0].contains("goes in reply to this message"));
        gate.add_permits(1);
        let post = next_post(&mut posts).await;
        assert_eq!(
            (&post.channel, &post.thread_id, &post.from, post.creator.as_ref()),
            (&ops, &thread, &bus.dev, Some(&bus.dev))
        );
        assert!(post.mentions(&ants_test_support::human()));
        assert!(post.text.contains("hold: task wake") && post.text.contains("@human the pull merged"), "{}", post.text);
        assert_eq!(post.in_reply_to, None);
        let (message, entry) = no_reply_on(&bus, &thread).await;
        assert_eq!(message, wake.id);
        assert!(matches!(entry, TimelineEntry::NoReply { why: NoReplyWhy::Steered, .. }), "{entry:?}");
        bus.until_acked(seq).await;
        bus.until_acked(wake_seq).await;
        eventually_every(Duration::from_millis(20), WAIT, "the human's channel mention", async || {
            bus.stored(&subject::inbox(&ants_test_support::human(), &bus.dev)).await == 1
        })
        .await;
        let raw = bus
            .stream
            .get_last_raw_message_by_subject(&subject::inbox(&ants_test_support::human(), &bus.dev))
            .await
            .unwrap();
        let mention: Envelope = serde_json::from_slice(&raw.payload).unwrap();
        assert_eq!(mention.mention.unwrap().post, post.id);
        let mention = next_envelope(&mut to_human).await;
        assert_eq!(mention.mention.as_ref().map(|mention| mention.post), Some(post.id));
        assert!(timeout(QUIET, to_human.next()).await.is_err(), "no direct answer to human");
        assert!(timeout(QUIET, posts.next()).await.is_err(), "the superseded wake posts no duplicate");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 1);
    assert!(log.locked().prompts[0].contains(&crate::channel::task_note(&ops, &thread)));
    assert!(timeout(QUIET, to_keeper.next()).await.is_err(), "nothing goes to keeper");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_forge_notice_keeps_the_explicit_channel_of_the_task_wake_it_supersedes() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let (task, thread, fence) = super::handling::task_channel_attempt(&bus, Some(&ops)).await;
    let stores = crate::tasks::Stores::open(&bus.js, None).await.unwrap();
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let wake = Envelope::on_thread(thread.clone(), bus.dev.clone(), bus.dev.clone(), "hold: task wake")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, fence));
    let wake_seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the task wake prompt to run", || log.locked().prompted == 1).await;
        let row = stores.due(&bus.dev).await.unwrap().into_iter().find(|row| row.task == task).unwrap();
        stores.queue.delete(&row.key()).await.unwrap();
        let (_, seq) = bus.send_from(UserId::keeper(), &thread, "the pull merged").await;
        until("the forge notice to join", || log.locked().steered.len() == 1).await;
        assert!(log.locked().steered[0].contains(&crate::channel::task_note(&ops, &thread)));
        gate.add_permits(1);
        let post = next_post(&mut posts).await;
        assert_eq!((&post.channel, &post.thread_id), (&ops, &thread));
        assert!(post.text.contains("the pull merged"), "{}", post.text);
        bus.until_acked(seq).await;
        bus.until_acked(wake_seq).await;
        assert!(timeout(QUIET, posts.next()).await.is_err());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_human_reply_marked_queue_waits_behind_the_running_prompt() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &t1)).await.unwrap();
    bus.client.flush().await.unwrap();
    bus.send(&t1, "hold a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let later = Envelope {
            queue: true,
            ..Envelope::on_thread(t1.clone(), ants_test_support::human(), bus.dev.clone(), "b")
        };
        bus::publish_json(&bus.js, later.subject(), &later, None).await.unwrap();
        let ahead = timeout(WAIT, async {
            loop {
                let msg = statuses.next().await.unwrap();
                let event: StatusEvent = serde_json::from_slice(&msg.payload).unwrap();
                if let StatusUpdate::Queued { message, ahead } = event.update {
                    break (message, ahead);
                }
            }
        })
        .await
        .expect("no queued status");
        assert_eq!(ahead, (later.id, 1), "it waits behind the prompt running");
        assert_eq!(log.locked().cancelled, 0, "a queued reply does not interrupt");
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()), "the prompt finishes");
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_channel_post_a_steer_took_the_answer_from_gets_no_notice_post() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (ops, mut replies) = bus.channel("ops", &["human", "dev-a"]).await;
    let root = ChannelPost::new(ops.clone(), ants_test_support::human(), "@dev-a a\nhold: a");
    bus.post(&root).await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the channel prompt to run", || log.locked().prompted == 1).await;
        let sent = ChannelPost::on_thread(ops, root.thread_id.clone(), ants_test_support::human(), "@dev-a b");
        let seq = bus.post(&sent).await;
        until("the post to join", || log.locked().steered.len() == 1).await;
        gate.add_permits(1);
        let answer = next_post(&mut replies).await;
        assert_eq!(answer.in_reply_to, Some(sent.id));
        assert!(answer.text.contains("\n+ [ants] human sent this message"), "{}", answer.text);
        assert!(answer.text.contains("hold: a"), "{}", answer.text);
        bus.until_posts_acked(seq).await;
        assert!(timeout(Duration::from_millis(300), replies.next()).await.is_err(), "no notice is posted");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 1);
}

#[tokio::test]
async fn a_human_channel_reply_automatically_steers_but_replies_of_ants_do_not() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (ops, mut replies) = bus.channel("ops", &["human", "dev-a", "dev-b"]).await;
    let root = ChannelPost::new(ops.clone(), "dev-b".parse().unwrap(), "@dev-a stall");
    bus.post(&root).await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the channel prompt to run", || log.locked().prompted == 1).await;
        let queued = ChannelPost {
            in_reply_to: Some(root.id),
            ..ChannelPost::on_thread(ops.clone(), root.thread_id.clone(), "dev-b".parse().unwrap(), "@dev-a queued")
        };
        bus.post(&queued).await;
        let ignored =
            ChannelPost::on_thread(ops.clone(), root.thread_id.clone(), ants_test_support::human(), "not addressed");
        let seq = bus.post(&ignored).await;
        eventually_every(Duration::from_millis(20), WAIT, "the other posts to arrive", async || {
            let info = bus.stream.consumer_info(ants_proto::chan_consumer(&bus.dev)).await.unwrap();
            info.delivered.stream_sequence >= seq
        })
        .await;
        assert_eq!(log.locked().cancelled, 0, "ant replies and unaddressed human posts do not interrupt");

        let sent = ChannelPost::on_thread(ops, root.thread_id.clone(), ants_test_support::human(), "@dev-a go left");
        let seq = bus.post(&sent).await;
        let partial = next_post(&mut replies).await;
        assert_eq!(partial.in_reply_to, Some(root.id));
        assert_eq!(partial.text, "partial\n\n[ants] human interrupted the prompt to steer dev-a with a new message.");
        let steered = next_post(&mut replies).await;
        assert_eq!(steered.in_reply_to, Some(sent.id), "the human reply goes ahead of the ant's queued post");
        assert!(steered.text.starts_with("s1: [ants] human interrupted the previous prompt"), "{}", steered.text);
        assert!(steered.text.contains("@dev-a go left"), "{}", steered.text);
        assert_eq!(next_post(&mut replies).await.in_reply_to, Some(queued.id), "the queued post still runs");
        bus.until_posts_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let log = log.locked();
    assert_eq!((log.cancelled, log.prompted, log.new_sessions), (1, 3, 1));
    assert!(log.loaded.is_empty());
}
