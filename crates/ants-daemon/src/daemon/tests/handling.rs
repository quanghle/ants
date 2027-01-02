//! Handling a message: retries, withdrawals before the prompt, wakes of an attempt at a task whose turn passed dropped
//! before it (the attempt ended, or moved past them, or ended by the takeover they wait for), and attempts cut off,
//! recorded or leaving the harness's answer on the machine before a crash, or answered before their consumer was lost;
//! the answer to the wake of a task's thread started in a channel posted on that thread, also when a forge notice
//! starts or joins the turn.

use super::*;

fn prepare_blocker(recipient: &UserId, generation: u64, line: &str) -> ants_proto::TaskOp {
    use ants_proto::{BlockerBatchDraft, BlockerBatchItem, BlockerReceiptKey, TaskOp};

    let key = BlockerReceiptKey {
        board: "sq".parse().unwrap(),
        recipient: recipient.clone(),
        tier: 0,
        incident_id: format!("wait_cycle:fixture-{generation}"),
        episode_id: "episode".to_owned(),
    };
    let batch = BlockerBatchDraft { items: vec![BlockerBatchItem { key, line: line.to_owned() }], overflow_count: 0 };
    TaskOp::PrepareBlockerBatch { expected_generation: generation, expected_active: None, batch }
}

#[tokio::test]
async fn queued_own_navigator_wakes_prompt_only_the_navigation_still_current() {
    use ants_proto::{Navigate, NavigateAction, TrailLimits, TrailSource};

    let Some((mut bus, _)) = Bus::start().await else { return };
    let (tx, mut sent) = tokio::sync::mpsc::unbounded_channel();
    let outbox: crate::mcp::Outbox = Arc::new(move |message| {
        let tx = tx.clone();
        Box::pin(async move { tx.send(message).map_err(|e| anyhow::anyhow!("{e}")) })
    });
    let trails = bus.conduct_with(outbox).await;
    let driving = tokio::spawn({
        let trails = trails.clone();
        async move { trails.serve().await }
    });
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let (hold, _) = bus.send(&thread, "hold: current turn").await;
    let start = |thread| crate::trail::StartRun {
        trail: TrailSource::Goal("Find a saved trail".to_owned()),
        args: serde_json::Value::Null,
        owner: Some(ants_test_support::human()),
        origin: ants_proto::provider::Origin {
            by: ants_proto::provider::Starter::Human { user: ants_test_support::human() },
            channel: None,
        },
        untrusted_task: false,
        thread,
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let stale = trails.start(start(thread.clone())).await.unwrap();
    let stale_wake = loop {
        let message = sent.recv().await.unwrap();
        if message.navigates.as_ref().is_some_and(|wake| wake.run == stale) {
            break message;
        }
    };
    let current_thread = ThreadId::generate();
    let current = trails.start(start(current_thread.clone())).await.unwrap();
    let current_wake = loop {
        let message = sent.recv().await.unwrap();
        if message.navigates.as_ref().is_some_and(|wake| wake.run == current) {
            break message;
        }
    };
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the turn holding the queued wakes", || log.locked().prompted == 1).await;
        let publish =
            async |message: &Envelope| bus::publish_json(&bus.js, message.subject(), message, None).await.unwrap();
        let stale_seq = publish(&stale_wake).await;
        let since = stale_wake.navigates.as_ref().unwrap().since;
        trails
            .navigate(
                &bus.dev,
                Navigate {
                    run: stale.clone(),
                    since,
                    action: NavigateAction::Finish,
                    trail: None,
                    at: None,
                    state: None,
                    outcome: None,
                    reason: "finished in the starting turn".to_owned(),
                },
            )
            .await
            .unwrap();
        gate.add_permits(1);
        bus.until_acked(stale_seq).await;
        assert_eq!(log.locked().prompted, 1, "the stale wake was acked without a prompt");
        assert!(log.locked().prompts.iter().any(|prompt| prompt.contains("hold: current turn")));
        assert!(!log.locked().prompts.iter().any(|prompt| prompt.contains(&stale.to_string())));
        let current_seq = publish(&current_wake).await;
        until("the current navigator's prompt", || log.locked().prompted == 2).await;
        gate.add_permits(1);
        bus.until_acked(current_seq).await;
        assert!(log.locked().prompts.iter().any(|prompt| prompt.contains(&current.to_string())));
        assert_eq!(hold.thread_id, thread);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    driving.abort();
    let _ = driving.await;
}

#[tokio::test]
async fn queued_rating_invitations_prompt_ended_unrated_runs_but_not_rated_runs() {
    use ants_proto::{RatingOutcome, RunState, TrailRun};

    let Some((mut bus, _)) = Bus::start().await else { return };
    let trails = bus.conduct().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let (hold, _) = bus.send(&thread, "hold: current turn").await;
    let now = chrono::Utc::now();
    let run = |thread| TrailRun {
        thread,
        ..ants_test_support::trail_run(&bus.dev, None, RunState::Done { result: serde_json::Value::Null }, now)
    };
    let (rated, unrated) = (run(thread.clone()), run(ThreadId::generate()));
    let runs = bus.js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    for run in [&rated, &unrated] {
        runs.put(run.key(), serde_json::to_vec(run).unwrap().into()).await.unwrap();
    }
    let invitation = |run| crate::trail::invitation(&bus.dev, run, Some(false)).unwrap();
    let (rated_wake, unrated_wake) = (invitation(&rated), invitation(&unrated));
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the turn holding the rating invitations", || log.locked().prompted == 1).await;
        let publish =
            async |message: &Envelope| bus::publish_json(&bus.js, message.subject(), message, None).await.unwrap();
        let rated_seq = publish(&rated_wake).await;
        trails.rate(&rated, RatingOutcome::Worked, "test queued ratings", "it worked").await.unwrap();
        gate.add_permits(1);
        bus.until_acked(rated_seq).await;
        assert_eq!(log.locked().prompted, 1, "a rating made in the starting turn suppresses its queued invitation");
        let unrated_seq = publish(&unrated_wake).await;
        until("the unrated conductor's prompt", || log.locked().prompted == 2).await;
        gate.add_permits(1);
        bus.until_acked(unrated_seq).await;
        assert!(log.locked().prompts.iter().any(|prompt| prompt.contains(&unrated.run.to_string())));
        assert!(!log.locked().prompts.iter().any(|prompt| prompt.contains(&rated.run.to_string())));
        assert_eq!(hold.thread_id, thread);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn blocker_digest_uses_keeper_text_and_recovers_settlement_before_ack() {
    use ants_proto::{Requester, TaskOp, TaskOutcome, TaskRequest};

    use crate::hub::{Finding, Object, Problem, apply};
    use crate::tasks::keeper::{Keeping, tests::with_board};

    let Some((bus, mut replies)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    apply(&bus.js, &Finding { object: Object::ForgeCursors, problem: Problem::Missing }).await.unwrap();
    let keeper = Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let board = "sq".parse::<ants_proto::BoardPrefix>().unwrap();
    let requester = Requester::Ant(bus.dev.clone());
    let ask = async |op| keeper.ask(&TaskRequest::new(&requester, op)).await.unwrap().unwrap();
    let prepare = async |generation: u64, line: &str| {
        let TaskOutcome::BatchPrepared { batch } = ask(prepare_blocker(&bus.dev, generation, line)).await else {
            panic!("expected a prepared blocker digest");
        };
        Envelope::on_thread(
            crate::tasks::leads::digest_thread(&bus.dev),
            bus.dev.clone(),
            bus.dev.clone(),
            "untrusted wake body",
        )
        .woken_by(crate::provider::ANTS)
        .waking(batch.batch_id)
    };
    let publish =
        async |envelope: &Envelope| bus::publish_json(&bus.js, envelope.subject(), envelope, None).await.unwrap();
    let read = async || {
        let TaskOutcome::BlockerLedger { ledger } =
            ask(TaskOp::ReadBlockerLedger { boards: vec![board.clone()] }).await
        else {
            panic!("expected the blocker ledger");
        };
        ledger
    };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let evidence = "The keeper's blocker evidence";
        let first = prepare(0, evidence).await;
        let malformed = Envelope { id: ants_proto::Uuid::nil(), ..first.clone() };
        bus.until_acked(publish(&malformed).await).await;
        assert!(read().await.receipts.is_empty());
        bus.until_acked(publish(&first).await).await;
        let ledger = read().await;
        assert_eq!(ledger.receipts.len(), 1);
        assert!(ledger.active_batch.is_none());

        let recovered = prepare(1, evidence).await;
        assert!(matches!(
            ask(TaskOp::TakeBlockerBatch {
                batch_id: recovered.wake_id().unwrap().to_owned(),
                message_id: recovered.id,
            })
            .await,
            TaskOutcome::BatchAccepted { .. }
        ));
        bus.marks.answered.add_quiet(&recovered).await.unwrap();
        bus.until_acked(publish(&recovered).await).await;
        assert_eq!(read().await.receipts.len(), 2);

        let duplicate = Envelope { id: ants_proto::Uuid::now_v7(), ..first };
        bus.until_acked(publish(&duplicate).await).await;
        let withdrawn = prepare(2, evidence).await;
        assert!(withdraw(&bus, &withdrawn).await.is_none());
        bus.until_acked(publish(&withdrawn).await).await;
        let notice = next_envelope(&mut replies).await;
        assert_eq!(notice.in_reply_to, Some(withdrawn.id));
        assert_eq!(notice.notice, Some(ants_proto::NoticeKind::Withdrawn));

        let replaced = prepare(3, evidence).await;
        assert!(
            crate::delivery::attempts::withdraw(&bus.markers, &bus.dev, &replaced.id, &bus.dev, None)
                .await
                .unwrap()
                .is_none()
        );
        bus.until_acked(publish(&replaced).await).await;
        let ledger = read().await;
        assert_eq!(ledger.receipts.len(), 2);
        assert!(ledger.active_batch.is_none());

        {
            let log = log.locked();
            assert_eq!(log.prompts.len(), 1, "{:?}", log.prompts);
            assert!(log.prompts[0].contains(evidence), "{:?}", log.prompts);
            assert!(!log.prompts[0].contains("untrusted wake body"), "{:?}", log.prompts);
        }

        let overflow = prepare(4, "overflows").await.with_owner(Some(ants_test_support::human()));
        bus.until_acked(publish(&overflow).await).await;
        let ledger = read().await;
        assert_eq!(ledger.receipts.len(), 2);
        assert!(ledger.active_batch.is_none(), "the context overflow must abandon the batch");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_failed_message_is_retried_before_the_rest_of_its_thread() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "flaky a").await;
    bus.send_ant(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // The failed attempt may have run tools too, so the retry carries the warning.
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), warned("flaky a")));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        let ends: Vec<_> = ends_on(&bus, &t1, 3).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Failed, PromptEnd::Replied, PromptEnd::Replied], "each run's end");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, [warned("flaky a"), "b".to_owned()]);
    assert_eq!(bus.unacked().await, 0);
}

/// Sense keeping none of the ant's data, for want of a host connection, leaves the ant served: it answers another ant,
/// and as a sage the review that ant asks of it, each message taken once.
#[tokio::test]
async fn an_ant_whose_sense_keeps_no_data_answers_other_ants_and_their_reviews() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let sense = crate::sense::Sense::new(crate::provider::wake::Wakers::default());
    sense.serve(&bus.dev, &bus._server.dir().join("dev-a"), None);
    bus.sense = Some(sense);
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (asked, reviewed) = (ThreadId::generate(), ThreadId::generate());
    bus.send_from(dev_b.clone(), &asked, "hello").await;
    let review = Envelope::on_thread(reviewed.clone(), dev_b, bus.dev.clone(), "review this")
        .with_allow(Some(ants_proto::REVIEW_ALLOW.map(str::to_owned).to_vec()));
    let last = bus::publish_json(&bus.js, review.subject(), &review, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut answered = [next_envelope(&mut to_dev_b).await.thread_id, next_envelope(&mut to_dev_b).await.thread_id];
        answered.sort();
        let mut expected = [asked.clone(), reviewed.clone()];
        expected.sort();
        assert_eq!(answered, expected);
        bus.until_acked(last).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 2, "each message prompted once");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_review_asked_by_a_live_sage_is_declined_unprompted() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    bus.put_colony_with(&"dev-c".parse().unwrap(), |entry| entry.sage = Some(dev_b.clone())).await;
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let review = Envelope::on_thread(ThreadId::generate(), dev_b.clone(), bus.dev.clone(), "review this")
        .with_allow(Some(ants_proto::REVIEW_ALLOW.map(str::to_owned).to_vec()));
    let last = bus::publish_json(&bus.js, review.subject(), &review, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(last).await;
        let answer = next_envelope(&mut to_dev_b).await;
        assert_eq!((&answer.from, &answer.to), (&bus.dev, &dev_b));
        assert_eq!(answer.thread_id, review.thread_id);
        assert_eq!(answer.in_reply_to, Some(review.id));
        assert_eq!(answer.text, "[ants] dev-a declines the review: a sage is reviewed by no one.");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 0);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_thread_is_told_started_in_the_repository_of_the_workdir_by_its_first_message_only() {
    use ants_proto::provider::{EventKind, Origin, Starter};

    use crate::provider::events::{Lifecycle, tests};
    let Some((mut bus, _)) = Bus::start().await else { return };
    let provider = tests::Recording::taking_events();
    let outbox = tests::outbox_to(provider.clone()).await;
    let home = ants_test_support::scratch_dir("handling-lifecycle");
    let workdir = home.join("repo");
    std::fs::create_dir_all(workdir.join(".git")).unwrap();
    std::fs::write(workdir.join(".git/config"), "[remote \"origin\"]\n\turl = git@github.com:o/r.git\n").unwrap();
    bus.lifecycle = Lifecycle::open(&outbox, &bus.dev, "id-1", &home).await.map(|l| l.with_workdir(workdir));
    let mut replies = bus.replies().await;
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&t1, "a").await;
    bus.send_ant(&t1, "b").await;
    bus.send_ant(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        for _ in 0..3 {
            next_reply(&mut replies).await;
        }
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    tests::took(&provider, 3).await;
    let started = |thread: &ThreadId, user: &str| {
        let user = user.parse().unwrap();
        let by = if thread == &t1 { Starter::Human { user } } else { Starter::Ant { user } };
        let repo = Some("github.com/o/r".to_owned());
        (Some(thread.clone()), EventKind::ThreadStarted { origin: Origin { by, channel: None }, repo })
    };
    let mut told: Vec<_> =
        provider.got.locked().iter().map(|event| (event.thread.clone(), event.kind.clone())).collect();
    told.sort_by_key(|(thread, _)| thread.as_ref().map(|thread| u8::from(thread == &t2)));
    assert_eq!(told, [(None, EventKind::AntAdded), started(&t1, "human"), started(&t2, "dev-b")]);
    std::fs::remove_dir_all(home).unwrap();
}

#[tokio::test]
async fn a_prompt_ending_with_a_plan_tells_the_plan_as_last_reported_and_one_without_tells_none() {
    use ants_proto::PlanStep;
    use ants_proto::provider::EventKind;

    use crate::provider::events::{Lifecycle, tests};
    let Some((mut bus, _)) = Bus::start().await else { return };
    let provider = tests::Recording::taking_events();
    let outbox = tests::outbox_to(provider.clone()).await;
    let home = ants_test_support::scratch_dir("handling-plan");
    bus.lifecycle = Lifecycle::open(&outbox, &bus.dev, "id-1", &home).await;
    let mut replies = bus.replies().await;
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    bus.send(&thread, "plans").await;
    bus.send(&thread, "no plan").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        for _ in 0..2 {
            next_reply(&mut replies).await;
        }
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    tests::took(&provider, 3).await;
    // Both prompts ended before the daemon stopped, their events queued: a fourth would be in the queue by now.
    eventually_every(Duration::from_millis(1), WAIT, "the queued events to be taken", async || {
        outbox.pending(&home).await.is_empty()
    })
    .await;
    let told: Vec<_> = provider.got.locked().iter().map(|event| event.kind.clone()).collect();
    let step = |content: &str, status: &str| PlanStep { content: content.into(), status: status.into() };
    let steps = vec![step("Read the code", "completed"), step("Write the fix", "in_progress")];
    assert!(matches!(told[..], [EventKind::AntAdded, EventKind::ThreadStarted { .. }, _]), "{told:?}");
    assert_eq!(told[2..], [EventKind::ThreadPlanned { steps }]);
    std::fs::remove_dir_all(home).unwrap();
}

/// Ask the daemon which messages it holds until it answers, as the daemon may not listen yet.
async fn queue(bus: &Bus) -> ants_proto::QueueReply {
    queue_with(bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await
}

/// Withdraw `message` as the human, returning the mark found instead if the withdrawal lost.
async fn withdraw(bus: &Bus, message: &Envelope) -> Option<ants_proto::MessageMark> {
    crate::delivery::attempts::withdraw(&bus.markers, &bus.dev, &message.id, &ants_test_support::human(), None)
        .await
        .unwrap()
}

const WITHDRAWN: &str = "[ants] Withdrawn by human before dev-a was prompted with it (ants withdraw).";

#[tokio::test]
async fn a_queued_message_is_listed_and_withdrawn_while_the_running_prompt_goes_on() {
    use ants_proto::MessageMark;
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, a_seq) = bus.send(&t1, "hold a").await;
    let (b, b_seq) = bus.send_ant(&t1, "b").await;
    let (c, c_seq) = bus.send_ant(&t1, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let listed = timeout(WAIT, async {
            loop {
                let answer = queue(&bus).await;
                if answer.messages.len() == 3 {
                    return answer;
                }
            }
        })
        .await
        .expect("all three in hand");
        let at = |m: &QueuedMessage| (m.id, m.seq.get(), m.running, m.ahead, m.from.clone(), m.thread_id.clone());
        let human = ants_test_support::human();
        assert_eq!(
            listed.messages.iter().map(at).collect::<Vec<_>>(),
            [
                (a.id, a_seq, true, 0, human.clone(), t1.clone()),
                (b.id, b_seq, false, 1, b.from.clone(), t1.clone()),
                (c.id, c_seq, false, 2, c.from.clone(), t1.clone()),
            ]
        );
        let inbox = listed.inbox.expect("the inbox consumer's place");
        assert_eq!((inbox.delivered.get(), inbox.undelivered), (c_seq, 0));

        assert_eq!(withdraw(&bus, &b).await, None, "b is withdrawn");
        assert!(
            matches!(withdraw(&bus, &b).await, Some(MessageMark::Withdrawn { by, .. }) if by == human),
            "withdrawn once"
        );
        assert!(
            matches!(withdraw(&bus, &a).await, Some(MessageMark::Started { .. })),
            "a running prompt is cancelled, not withdrawn"
        );
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.text.as_str(), notice.in_reply_to, &notice.thread_id), (WITHDRAWN, Some(b.id), &t1));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "c".to_owned()), "the thread goes on");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["hold a", "c"], "b never reached the harness");
    assert_eq!(bus.unacked().await, 0);
    assert!(matches!(mark_of(&bus, &a).await, Some(MessageMark::Finished { .. })));
    assert!(matches!(withdraw(&bus, &c).await, Some(MessageMark::Finished { .. })), "c is answered already");
}

/// A message told it waits, then withdrawn, ends its turn with the ant idle on the thread: the clients that heard its
/// turn come take the thread for one at work until then.
#[tokio::test]
async fn a_message_withdrawn_after_it_was_told_it_waits_ends_with_the_ant_idle() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &t1)).await.unwrap();
    bus.client.flush().await.unwrap();
    bus.send(&t1, "hold a").await;
    let (b, _) = bus.send_ant(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut next = async || {
            let msg = timeout(WAIT, statuses.next()).await.expect("no status").unwrap();
            serde_json::from_slice::<StatusEvent>(&msg.payload).unwrap().update
        };
        while next().await != (StatusUpdate::Queued { message: b.id, ahead: 1 }) {}
        until("the prompt to run", || log.locked().prompted == 1).await;
        assert_eq!(withdraw(&bus, &b).await, None, "b is withdrawn");
        gate.add_permits(1);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "hold a".to_owned()));
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (WITHDRAWN, Some(b.id)));
        while next().await != (StatusUpdate::Queued { message: b.id, ahead: 0 }) {}
        let idle = StatusUpdate::State { state: State::Idle };
        assert_eq!(next().await, idle, "b's turn ends with the ant idle on the thread");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["hold a"], "b never reached the harness");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_awaiting_its_retry_is_listed_ahead_of_its_thread_and_withdrawn_before_it() {
    use ants_proto::MessageMark;
    let Some((mut bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    // Long enough for the listing to find the message between its attempts.
    bus.retry_delay = Duration::from_secs(3);
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, a_seq) = bus.send(&t1, "doomed a").await;
    let (b, b_seq) = bus.send_ant(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the first attempt", || log.locked().doomed == 1).await;
        gate.add_permits(1);
        until("the first attempt to fail", || log.locked().doomed_failed == 1).await;
        let listed = timeout(WAIT, async {
            loop {
                let answer = queue(&bus).await;
                if answer.messages.first().is_some_and(|m| m.redelivery) {
                    return answer;
                }
            }
        })
        .await
        .expect("a listed as awaiting its retry");
        let at = |m: &QueuedMessage| (m.id, m.seq.get(), m.running, m.ahead, m.redelivery);
        assert_eq!(
            listed.messages.iter().map(at).collect::<Vec<_>>(),
            [(a.id, a_seq, false, 0, true), (b.id, b_seq, false, 1, false)]
        );
        let inbox = listed.inbox.expect("the inbox consumer's place");
        assert_eq!((inbox.delivered.get(), inbox.undelivered, inbox.ack_pending), (b_seq, 0, 2), "{inbox:?}");
        assert!(inbox.acked.get() < a_seq, "{inbox:?}");
        assert!(listed.posts.is_some(), "the channel consumer's place");
        assert!(matches!(mark_of(&bus, &a).await, Some(MessageMark::Retrying { .. })));
        assert_eq!(withdraw(&bus, &a).await, None, "a awaits its retry, withdrawable");
        let notice = next_envelope(&mut replies).await;
        let withdrawn = "[ants] Withdrawn by human before dev-a retried it after a failed attempt (ants withdraw).";
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (withdrawn, Some(a.id)));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()), "the thread goes on");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().doomed, 1, "the retry never reached the harness");
    assert!(matches!(mark_of(&bus, &a).await, Some(MessageMark::Withdrawn { .. })));
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_withdrawn_before_its_delivery_is_never_prompted() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let (a, a_seq) = bus.send(&t1, "a").await;
    assert_eq!(withdraw(&bus, &a).await, None);
    bus.send(&t2, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut texts = HashMap::new();
        for _ in 0..2 {
            let reply = next_envelope(&mut replies).await;
            texts.insert(reply.thread_id, reply.text);
        }
        assert_eq!(texts[&t1], WITHDRAWN);
        assert!(texts[&t2].ends_with(": b"), "{}", texts[&t2]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    bus.until_acked(a_seq).await;
    assert_eq!(log.locked().answered, ["b"]);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_withdrawn_message_redelivered_after_a_crash_is_acked_unprompted() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (progress_every, ack_wait) = (Duration::from_millis(100), ack_wait(Duration::from_millis(100)));
    let (launch, log, _) = fake::launch();
    let store = SessionStore::memory();
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold a").await;
    let (b, _) = bus.send(&t1, "b").await;

    // Withdrawn while it waits in hand behind a, then the daemon stops mid-prompt: both are redelivered.
    let pool = Pool::new(launch.clone(), store.clone(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let crash = async {
        until("the prompt to reach the harness", || log.locked().prompted == 1).await;
        assert_eq!(withdraw(&bus, &b).await, None);
        ctrl_c.add_permits(2);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), crash);
    drop(pool);

    let pool = Pool::new(launch, store, 2, IDLE);
    let check = async {
        // b, handed back at once, may come back before a.
        let mut texts = vec![next_envelope(&mut replies).await.text, next_envelope(&mut replies).await.text];
        texts.sort();
        assert_eq!(texts, [WITHDRAWN.to_owned(), format!("s1: {}", warned("hold a"))]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), check);
    assert_eq!(log.locked().answered, [warned("hold a")], "b never reached the harness");
    assert_eq!(bus.unacked().await, 0);
    assert!(timeout(Duration::from_millis(200), replies.next()).await.is_err(), "one notice");
}

#[tokio::test]
async fn a_message_held_for_a_sign_in_can_be_withdrawn() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.signed_out = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert!(notice.text.contains("is not signed in"), "{}", notice.text);
        assert_eq!(withdraw(&bus, &a).await, None, "turned away unprompted, a is not started");
        log.locked().knobs.signed_out = false;
        assert_eq!(next_envelope(&mut replies).await.text, WITHDRAWN);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(log.locked().answered.is_empty());
    assert_eq!(bus.unacked().await, 0);
}

const WITHDRAWN_LIMITED: &str =
    "[ants] Withdrawn by human before dev-a retried it after holding it for a provider limit (ants withdraw).";
const WITHDRAWN_SIGNED_OUT: &str =
    "[ants] Withdrawn by human before dev-a retried it after holding it for a sign-in (ants withdraw).";

#[tokio::test]
async fn a_message_held_for_a_provider_limit_after_its_tools_ran_can_be_withdrawn() {
    use ants_proto::MessageMark;
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.limited = Some("API Error: 429 Too Many Requests, retry after 0.2s".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "tools 1 a").await;
    bus.send(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // Each try runs a tool before meeting the limit again; held, a awaits the next one, withdrawable.
        eventually_every(Duration::from_millis(10), WAIT, "a withdrawn while held for the limit", async || {
            matches!(mark_of(&bus, &a).await, Some(MessageMark::Retrying { held: Some(Hold::ProviderLimit), .. }))
                && withdraw(&bus, &a).await.is_none()
        })
        .await;
        log.locked().knobs.limited = None;
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (WITHDRAWN_LIMITED, Some(a.id)));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()), "the thread goes on");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["b"], "a never got past the limit");
    assert!(matches!(mark_of(&bus, &a).await, Some(MessageMark::Withdrawn { held: Some(Hold::ProviderLimit), .. })));
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_cut_off_then_held_for_a_sign_in_can_be_withdrawn() {
    use ants_proto::MessageMark;
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (progress_every, ack_wait) = (Duration::from_millis(100), ack_wait(Duration::from_millis(100)));
    let (launch, log, _) = fake::launch();
    let store = SessionStore::memory();
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "hold a").await;

    // The daemon stops mid-prompt; redelivered, a meets a signed-out harness and is held, its attempt cut off.
    let pool = Pool::new(launch.clone(), store.clone(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let crash = async {
        until("the prompt to reach the harness", || log.locked().prompted == 1).await;
        ctrl_c.add_permits(2);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), crash);
    drop(pool);
    log.locked().knobs.signed_out = true;

    let pool = Pool::new(launch, store, 2, IDLE);
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert!(notice.text.contains("is not signed in"), "{}", notice.text);
        eventually_every(Duration::from_millis(10), WAIT, "a held, awaiting a retry", async || {
            matches!(mark_of(&bus, &a).await, Some(MessageMark::Retrying { .. }))
        })
        .await;
        assert_eq!(withdraw(&bus, &a).await, None, "held for the sign-in, a is withdrawable");
        log.locked().knobs.signed_out = false;
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (WITHDRAWN_SIGNED_OUT, Some(a.id)));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), check);
    assert!(log.locked().answered.is_empty(), "a never reached the harness again");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_held_for_a_sign_in_after_its_tools_ran_can_be_withdrawn() {
    use ants_proto::MessageMark;
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (a, _) = bus.send(&t1, "tools 1 sign-out a").await;
    bus.send(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // The harness signs out once a's tool ran: held, a awaits the sign-in, withdrawable.
        let notice = next_envelope(&mut replies).await;
        assert!(notice.text.contains("is not signed in"), "{}", notice.text);
        eventually_every(Duration::from_millis(10), WAIT, "a held for the sign-in", async || {
            matches!(mark_of(&bus, &a).await, Some(MessageMark::Retrying { held: Some(Hold::SignIn), .. }))
        })
        .await;
        let listed = queue(&bus).await;
        assert!(listed.messages.iter().any(|m| m.id == a.id), "a is listed: {listed:?}");
        assert_eq!(withdraw(&bus, &a).await, None, "held for the sign-in, a is withdrawable");
        log.locked().knobs.signed_out = false;
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (WITHDRAWN_SIGNED_OUT, Some(a.id)));
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()), "the thread goes on");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompted, 2, "a reached the harness once, and b");
    assert_eq!(log.locked().answered, ["b"]);
    assert!(matches!(mark_of(&bus, &a).await, Some(MessageMark::Withdrawn { held: Some(Hold::SignIn), .. })));
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_first_delivery_is_prompted_as_sent_and_leaves_no_marker() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (_, seq) = bus.send(&t1, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "a".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["a"]);
    assert!(!bus.marked(seq).await, "the marker is removed with the ack");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_message_cut_off_mid_prompt_is_prompted_again_with_a_warning() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (progress_every, ack_wait) = (Duration::from_millis(100), ack_wait(Duration::from_millis(100)));
    let (launch, log, _) = fake::launch();
    let store = SessionStore::memory();
    let t1 = ThreadId::generate();
    let (_, seq) = bus.send(&t1, "hold a").await;

    // Stopped mid-prompt, as by a crash: the harness may have run tools, and the message was not acked.
    let pool = Pool::new(launch.clone(), store.clone(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let crash = async {
        // Not just the harness's start: stopped before its session is stored, the thread would start afresh.
        until("the prompt to reach the harness", || log.locked().prompted == 1).await;
        ctrl_c.add_permits(2);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), crash);
    // Its harness is still held mid-prompt, so it is dropped rather than shut down.
    drop(pool);
    assert!(bus.marked(seq).await, "the attempt is marked as started");
    assert!(log.locked().answered.is_empty());

    let pool = Pool::new(launch, store, 2, IDLE);
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), warned("hold a")));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, progress_every, ack_wait), check);
    {
        let log = log.locked();
        assert_eq!(log.answered, [warned("hold a")]);
        assert_eq!(log.loaded, ["s1"], "the session resumes, with the history of the cut-off attempt");
    }
    assert!(!bus.marked(seq).await);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_reply_recorded_before_a_crash_is_stored_once_without_a_prompt() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (ask, seq) = bus.send(&t1, "a").await;

    // The crashed attempt recorded its reply and stored it, but never acked.
    let reply = ask.reply(bus.dev.clone(), "s1: done before", Role::Human).unwrap();
    bus.marks.attempts.start(seq, &ask).await.unwrap();
    bus.marks.attempts.replied(seq, &ask, &Reply::Message(Box::new(reply.clone()))).await.unwrap();
    bus::publish_json(&bus.js, reply.subject(), &reply, Some(&reply_id(&bus.dev, &ask))).await.unwrap();
    assert_eq!(next_reply(&mut replies).await, (t1.clone(), "done before".to_owned()));

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().starts, 0, "not prompted again");
    let state = bus.stream.get_info().await.unwrap().state;
    assert_eq!(state.messages, 2, "the message and one copy of its reply");
    assert!(!bus.marked(seq).await);
    assert_eq!(bus.unacked().await, 0);
}

/// The daemon started after the loss knows only by the message's mark that it was answered.
#[tokio::test]
async fn a_message_answered_before_its_consumer_was_lost_is_acked_unprompted_by_the_next_daemon() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let thread = ThreadId::generate();
    for text in ["a", "b"] {
        bus.send(&thread, text).await;
        let pool = Pool::new(launch.clone(), SessionStore::memory(), 2, IDLE);
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            assert_eq!(next_reply(&mut replies).await.1, text);
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        assert_eq!(bus.unacked().await, 0);
        let consumer = ants_proto::inbox_consumer(&bus.dev);
        bus.js.delete_consumer_from_stream(&consumer, ants_proto::STREAM).await.unwrap();
    }
    assert_eq!(log.locked().answered, ["a", "b"]);
}

/// The harness's answer to `ask`, the message at stream sequence `seq`, kept on the machine by an attempt that started
/// and failed to make its reply.
async fn keep_answer(bus: &Bus, ask: &Envelope, seq: u64) {
    use crate::delivery::attempts::Given;
    bus.marks.attempts.start(seq, ask).await.unwrap();
    let (text, title) = ("s1: done before".to_owned(), Some("Kept".to_owned()));
    let given = Given { text, limit: None, unanswered: None, cut: None, tokens: 0, title, files: None };
    bus.marks.answered.keep_given(ask, &given).await.unwrap();
}

/// A message on the consumer's extra delivery, its attempts spent, whose harness answered one of them is no dead
/// letter: the answer kept on the machine is sent as its reply, the harness not prompted.
#[tokio::test]
async fn an_overdue_message_whose_answer_is_kept_is_answered_from_it_unprompted() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (ask, seq) = bus.send(&t1, "a").await;

    // Its attempts ran out without an outcome, one of them keeping the harness's answer.
    let consumer: PullConsumer = bus
        .stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(ants_proto::inbox_consumer(&bus.dev)),
            filter_subject: subject::inbox_of(&bus.dev),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: ACK_WAIT,
            max_deliver: MAX_DELIVER,
            max_ack_pending: 4,
            ..Default::default()
        })
        .await
        .unwrap();
    for delivery in 1..=MAX_ATTEMPTS {
        let mut batch = consumer.fetch().max_messages(1).expires(WAIT).messages().await.unwrap();
        let msg = batch.next().await.expect("a delivery").unwrap();
        assert_eq!(msg.info().unwrap().delivered, delivery);
        msg.ack_with(jetstream::AckKind::Nak(None)).await.unwrap();
    }
    keep_answer(&bus, &ask, seq).await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let reply = next_envelope(&mut replies).await;
        assert_eq!((reply.text.as_str(), reply.in_reply_to), ("s1: done before", Some(ask.id)));
        assert_eq!(reply.title.as_deref(), Some("Kept"));
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().starts, 0, "not prompted again");
    assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "no dead letter");
    assert!(bus.marks.answered.given(&ask).await.is_none(), "forgotten once the reply is recorded");
    assert!(!bus.marked(seq).await);
    assert_eq!(bus.unacked().await, 0);
}

/// Withdrawing a message that awaits its retry with the harness's answer kept on the machine forgets the answer.
#[tokio::test]
async fn a_message_withdrawn_while_its_answer_is_kept_leaves_no_answer_on_the_machine() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (ask, seq) = bus.send(&t1, "a").await;
    keep_answer(&bus, &ask, seq).await;
    assert_eq!(withdraw(&bus, &ask).await, None);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        let withdrawn = "[ants] Withdrawn by human before dev-a retried it after a failed attempt (ants withdraw).";
        assert_eq!((notice.text.as_str(), notice.in_reply_to), (withdrawn, Some(ask.id)));
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().starts, 0, "never prompted");
    assert!(bus.marks.answered.given(&ask).await.is_none(), "the kept answer went with the withdrawal");
    assert_eq!(bus.unacked().await, 0);
}

/// While no daemon of the ant serves, the assistant of a human withdraws a message of the human's, or one it sent for
/// the human, by a record under a key of its own, which the daemon honours as it takes the message up, telling the
/// human; one recorded by an ant the grant does not name, or after the message was taken up, withdraws nothing.
#[tokio::test]
async fn a_withdrawal_an_assistant_records_while_no_daemon_serves_is_honoured_before_the_prompt() {
    use crate::delivery::attempts::{Recorded, record_withdrawal};
    use ants_proto::{AssistantRecord, MessageMark};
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
    let [t1, t2, t3, t4] = [(); 4].map(|()| ThreadId::generate());
    let (a, _) = bus.send_from(alice.clone(), &t1, "a").await;
    let (b, _) = bus.send_from(alice.clone(), &t2, "b").await;
    let (c, _) = bus.send_from(alice.clone(), &t3, "c").await;
    let mut for_alice = Envelope::on_thread(t4.clone(), pa.clone(), bus.dev.clone(), "d");
    for_alice.on_behalf_of = Some(alice.clone());
    bus::publish_json(&bus.js, for_alice.subject(), &for_alice, None).await.unwrap();

    let record = async |message: &Envelope, assistant: &UserId| {
        record_withdrawal(&bus.markers, &bus.dev, &message.id, assistant, &alice).await
    };
    assert_eq!(record(&a, &pa).await.unwrap(), Recorded::Holds);
    assert_eq!(record(&for_alice, &pa).await.unwrap(), Recorded::Holds);
    assert_eq!(record(&b, &pb).await.unwrap(), Recorded::Holds, "stored, but pb is not alice's assistant");
    assert_eq!(
        bus.marks.attempts.take_up(&c, std::time::SystemTime::now()).await.unwrap(),
        crate::delivery::attempts::TakenUp::Started(None),
        "c is taken up"
    );
    assert!(matches!(record(&c, &pa).await.unwrap(), Recorded::Marked(MessageMark::Started { .. })), "too late");

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut texts = Vec::new();
        for _ in 0..5 {
            texts.push(next_envelope(&mut to_alice).await.text);
        }
        let has = |part: &str| texts.iter().any(|t| t.contains(part));
        assert!(has("[ants] Withdrawn by pa for alice before dev-a was prompted with it."), "{texts:?}");
        assert!(has(&format!("pa, as the assistant of alice, withdrew message {} from the queue", for_alice.id)));
        assert!(!has(&format!("withdrew message {}", a.id)), "a's withdrawal notice went to alice: {texts:?}");
        assert!(has(": b") && has(": c"), "{texts:?}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let mut answered = log.locked().answered.clone();
    answered.sort();
    assert_eq!(answered, ["b", "c"]);
    for message in [&a, &for_alice] {
        assert!(
            matches!(mark_of(&bus, message).await, Some(MessageMark::Withdrawn { by, on_behalf_of: Some(human), .. })
                if by == pa && human == alice)
        );
    }
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_schedule_s_trail_firing_is_never_prompted_and_its_failed_start_is_told_to_the_owner() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [hook, dev_b] = ants(["nightly", "dev-b"]);
    let start = ants_proto::TrailStart {
        trail: Some("review".parse().unwrap()),
        goal: None,
        args: serde_json::Value::Null,
        limits: ants_proto::TrailLimits::DEFAULT,
    };
    let firing = Envelope::new(hook.clone(), bus.dev.clone(), "Scheduled run of trail review.")
        .with_owner(Some(ants_test_support::human()))
        .from_webhook()
        .starting(Some(start.clone()));
    let seq = bus::publish_json(&bus.js, firing.subject(), &firing, None).await.unwrap();
    // An ant's message asking for a run is no firing: prompted as any other.
    let forged = Envelope::new(dev_b, bus.dev.clone(), "forged").starting(Some(start));
    let forged_seq = bus::publish_json(&bus.js, forged.subject(), &forged, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let told = next_envelope(&mut to_human).await;
        assert_eq!((told.in_reply_to, &told.thread_id), (Some(firing.id), &firing.thread_id));
        assert!(told.text.contains("could not start a run of trail review for nightly"), "{}", told.text);
        assert!(told.text.contains("the bus keeps no trail runs"), "{}", told.text);
        bus.until_acked(seq).await;
        bus.until_acked(forged_seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["forged"], "the firing prompts nothing");
}

/// A start wake of an attempt that ended, handed to the daemon again as JetStream redelivers what a stopped daemon held
/// unacked, after the daemon after it ended that attempt lost and started the next one on the same thread: it is acked
/// unprompted, so the ant is prompted only with the live attempt's wake.
#[tokio::test]
async fn the_wake_of_an_attempt_no_longer_live_is_acked_unprompted() {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    let Some((bus, _)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let assigned = create(&human(), "Fix the build", |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let t1 = ThreadId::generate();
    let as_dev = |change: TaskChange, fence: Option<u64>| {
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = fence;
        request.thread_id = fence.map(|_| t1.clone());
        request
    };
    let started = || TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: t1.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, lost) = applied(keeping.ask(&as_dev(started(), None)).await.unwrap());
    applied(keeping.ask(&as_dev(TaskChange::AttemptLost, Some(lost))).await.unwrap());
    let (_, live) = applied(keeping.ask(&as_dev(started(), None)).await.unwrap());
    let wake = |fence: u64, text: &str| {
        Envelope::on_thread(t1.clone(), bus.dev.clone(), bus.dev.clone(), text)
            .woken_by(crate::provider::ANTS)
            .waking(crate::tasks::dispatch::start_wake_id(&task, fence))
    };
    // The lost attempt's wake comes first, as the redelivery of the stopped daemon's message does.
    for envelope in [wake(lost, "the lost attempt starts"), wake(live, "the live attempt starts")] {
        bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();
    }

    let last = bus.stream.get_info().await.unwrap().state.last_sequence;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(last).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 1, "the live attempt's wake alone: {prompts:?}");
    assert!(prompts[0].contains("the live attempt starts"), "{prompts:?}");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn slow_task_wakes_recover_without_duplicate_work_or_fresh_dead_letters() {
    use ants_proto::{Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::applied;
    use crate::tasks::tests::ReadKind;

    let Some((mut bus, _)) = Bus::start().await else { return };
    let SlowWake { keeping, stores, task, fence, wake, last } = Box::pin(slow_wake_fixture(&mut bus)).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(gated_fake(launch), SessionStore::memory(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(last).await;
        let wake_seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        bus.until_acked(wake_seq).await;
        let request = |change| {
            let mut request =
                TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: task.clone(), change });
            request.fence = Some(fence);
            request.thread_id = Some(wake.thread_id.clone());
            request
        };
        applied(
            keeping
                .ask(&request(TaskChange::WaitSet {
                    wait: ants_proto::WaitSpec {
                        review_target: None,
                        kind: ants_proto::WaitKind::Time,
                        on: None,
                        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
                    },
                }))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        applied(
            keeping
                .ask(&request(TaskChange::Noted { note: crate::tasks::attempts::REMINDED.to_owned() }))
                .await
                .unwrap(),
        );
        stores.slow_reads(ReadKind::History, Duration::from_secs(4), 1);
        let remind =
            Envelope::on_thread(wake.thread_id.clone(), bus.dev.clone(), bus.dev.clone(), "the reminder notice")
                .woken_by(crate::provider::ANTS)
                .waking(crate::tasks::dispatch::remind_wake_id(&task, fence));
        let remind_seq = bus::publish_json(&bus.js, remind.subject(), &remind, None).await.unwrap();
        bus.until_acked(remind_seq).await;
        let before = stores.read_calls(ReadKind::History);
        applied(
            keeping
                .ask(&request(TaskChange::WaitSet {
                    wait: ants_proto::WaitSpec {
                        review_target: None,
                        kind: ants_proto::WaitKind::Time,
                        on: None,
                        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(2),
                    },
                }))
                .await
                .unwrap(),
        );
        stores.slow_reads(ReadKind::History, Duration::from_secs(4), 2);
        let stale = Envelope::on_thread(wake.thread_id.clone(), bus.dev.clone(), bus.dev.clone(), "the stale reminder")
            .woken_by(crate::provider::ANTS)
            .waking(crate::tasks::dispatch::remind_wake_id(&task, fence));
        let stale_seq = bus::publish_json(&bus.js, stale.subject(), &stale, None).await.unwrap();
        bus.until_acked(stale_seq).await;
        assert!(
            stores.read_calls(ReadKind::History) >= before + 3,
            "the scoped reminder evidence recovered after two timeouts"
        );
        let before = stores.read_calls(ReadKind::History);
        stores.fail_reads(ReadKind::History, "no answer reading", 2);
        let stale =
            Envelope::on_thread(wake.thread_id.clone(), bus.dev.clone(), bus.dev.clone(), "the stale raw reminder")
                .woken_by(crate::provider::ANTS)
                .waking(crate::tasks::dispatch::remind_wake_id(&task, fence));
        let stale_seq = bus::publish_json(&bus.js, stale.subject(), &stale, None).await.unwrap();
        bus.until_acked(stale_seq).await;
        assert!(
            stores.read_calls(ReadKind::History) >= before + 3,
            "the scoped reminder evidence recovered after two transient direct-KV errors"
        );
        assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "no fresh dead letters for slow reads");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.iter().filter(|p| p.contains("the ordinary lead digest")).count(), 1, "{prompts:?}");
    assert_eq!(prompts.iter().filter(|p| p.contains("the current wake")).count(), 1, "{prompts:?}");
    assert_eq!(prompts.iter().filter(|p| p.contains("the reminder notice")).count(), 1, "{prompts:?}");
    assert!(!prompts.iter().any(|p| p.contains("the stale reminder")), "{prompts:?}");
    assert!(!prompts.iter().any(|p| p.contains("the stale raw reminder")), "{prompts:?}");
}

struct SlowWake {
    keeping: crate::tasks::keeper::Keeping,
    stores: crate::tasks::Stores,
    task: ants_proto::TaskId,
    fence: u64,
    wake: Envelope,
    last: u64,
}

async fn slow_wake_fixture(bus: &mut Bus) -> SlowWake {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};
    use crate::tasks::tests::ReadKind;

    with_board(&bus.js).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let stores = crate::tasks::Stores::served(&bus.js, None, &bus.dev).await.unwrap();
    let assigned = create(&human(), "Slow wake", |draft| draft.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let start = TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: thread.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, fence) = applied(
        keeping
            .ask(&TaskRequest::new(
                &Requester::Ant(bus.dev.clone()),
                TaskOp::Change { task: task.clone(), change: start },
            ))
            .await
            .unwrap(),
    );
    let wake = Envelope::on_thread(thread, bus.dev.clone(), bus.dev.clone(), "the current wake")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, fence));
    let digest = Envelope::on_thread(
        crate::tasks::leads::digest_thread(&bus.dev),
        bus.dev.clone(),
        bus.dev.clone(),
        "the ordinary lead digest",
    );
    let last = bus::publish_json(&bus.js, digest.subject(), &digest, None).await.unwrap();
    stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
    stores.slow_reads(ReadKind::Task, Duration::from_secs(4), 1);
    bus.tasks = Some(stores.clone());
    let home = ants_test_support::scratch_dir("handling-slow-task-wake");
    let mcp = Mcp::start(
        bus.dev.clone(),
        &home,
        crate::mcp::jetstream_outbox(bus.js.clone()),
        crate::mcp::jetstream_colony(bus.js.clone()),
        Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone())),
        bus.humans.clone(),
        None,
    )
    .await
    .unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(stores.clone(), keeping.clone()));
    bus.mcp = Some(mcp);
    SlowWake { keeping, stores, task, fence, wake, last }
}

/// A start wake of an attempt the daemon before held, redelivered to this one before its takeover ended that attempt
/// lost: it waits for the takeover to settle the attempts held, then is acked unprompted, the attempt having ended.
#[tokio::test]
async fn the_wake_of_an_attempt_the_takeover_ends_waits_for_it_and_is_acked_unprompted() {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    let Some((mut bus, _)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let assigned = create(&human(), "Fix the build", |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let as_dev = |change: TaskChange, fence: Option<u64>| {
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = fence;
        request.thread_id = Some(thread.clone());
        request
    };
    let started = TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: thread.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, held) = applied(keeping.ask(&as_dev(started, None)).await.unwrap());
    let before = crate::tasks::attempts::lost::Before::none("this-run");
    bus.takeover = before.settled();
    let envelope = Envelope::on_thread(thread.clone(), bus.dev.clone(), bus.dev.clone(), "the held attempt starts")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, held));
    bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();
    let last = bus.stream.get_info().await.unwrap().state.last_sequence;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_in_hand(1).await;
        // Nothing marks the daemon holding it back, so the settle is checked over the time it takes to ack a message.
        tokio::time::sleep(QUIET).await;
        assert_eq!(bus.unacked().await, 1, "held back until the takeover settles");
        // The takeover ends the attempt the daemon before held, then tells the inbox.
        applied(keeping.ask(&as_dev(TaskChange::AttemptLost, Some(held))).await.unwrap());
        before.settled.send_replace(true);
        bus.until_acked(last).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(log.locked().prompts.is_empty(), "{:?}", log.locked().prompts);
    assert_eq!(bus.unacked().await, 0);
}

/// Wakes of an attempt still live, redelivered after the ant acted on them, as a daemon stopped before acking them
/// leaves them: the start wake once the ant set a wait, and the wake of a wait it set again since, are acked
/// unprompted; the wake of its last wait, fired, prompts the ant.
#[tokio::test]
async fn a_current_fired_wait_starts_once_after_a_saturated_harness_restart() {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest, WaitKind, WaitOutcome, WaitSpec};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    let Some((bus, _)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let assigned = create(&human(), "Fix the build", |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let as_dev = |change: TaskChange, fence: Option<u64>| {
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = fence;
        request.thread_id = Some(thread.clone());
        request
    };
    let started = TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: thread.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, fence) = applied(keeping.ask(&as_dev(started, None)).await.unwrap());
    let deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);
    let set = || TaskChange::WaitSet {
        wait: WaitSpec {
            review_target: None,
            kind: WaitKind::PullRequest,
            on: Some("https://anthub.quangle.net/quang/solid-squid#239".to_owned()),
            deadline,
        },
    };
    let fired = || TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
    let stores = crate::tasks::Stores::served(&bus.js, None, &bus.dev).await.unwrap();
    let mut waits = Vec::new();
    for _ in 0..2 {
        applied(keeping.ask(&as_dev(set(), Some(fence))).await.unwrap());
        applied(keeping.ask(&as_dev(fired(), Some(fence))).await.unwrap());
        waits.push(stores.last(&task).await.unwrap().unwrap().wait.unwrap());
    }
    let wake = |id: String, text: &str| {
        Envelope::on_thread(thread.clone(), bus.dev.clone(), bus.dev.clone(), text)
            .woken_by(crate::provider::ANTS)
            .waking(id)
    };
    let wakes = [
        wake(crate::tasks::dispatch::start_wake_id(&task, fence), "the attempt starts"),
        wake(crate::tasks::waits::wake_id(&task, fence, &waits[0]), "the first wait fired"),
        wake(crate::tasks::waits::wake_id(&task, fence, &waits[1]), "the last wait fired"),
    ];
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let peers = [ThreadId::generate(), ThreadId::generate()];
    for peer in &peers {
        bus.send(peer, "hold: the slot").await;
    }
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    let current_id = wakes[2].wake_id().unwrap().to_owned();
    let superseded_id = wakes[1].wake_id().unwrap().to_owned();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("both peers to occupy their slots", || log.locked().prompted == 2).await;
        let mut draining = pool.restart().working;
        draining.sort();
        let mut expected = peers.clone();
        expected.sort();
        assert_eq!(draining, expected, "{:?}", log.locked().prompts);
        for envelope in wakes {
            crate::bus::publish(&bus.js, &envelope).await.unwrap();
        }
        bus.send(&thread, "follow the current wake").await;
        let last = bus.stream.get_info().await.unwrap().state.last_sequence;
        eventually_every(Duration::from_millis(10), WAIT, "the current wake to reach the full pool", async || {
            progress.get(&current_id).await.unwrap().is_some_and(|wake| {
                wake.delivered_at.is_some() && wake.capacity_hold == Some(ants_proto::WakeCapacityHold::PoolAtCapacity)
            })
        })
        .await;
        let waiting = progress.get(&current_id).await.unwrap().unwrap();
        assert!(waiting.queued_at.is_some());
        assert!(waiting.admitted_at.is_none());
        assert!(waiting.started_at.is_none());
        assert_eq!(log.locked().prompted, 2, "waiting for the existing prompts to drain");

        gate.add_permits(2);
        bus.until_acked(last).await;
        let ran = until_wake_started(&progress, &current_id).await;
        assert!(ran.queued_at <= ran.delivered_at && ran.delivered_at <= ran.admitted_at);
        assert!(ran.admitted_at.is_some() && ran.admitted_at <= ran.started_at);
        assert_eq!(ran.capacity_hold, None, "admission cleared the capacity hold");
        assert!(progress.get(&superseded_id).await.unwrap().unwrap().started_at.is_none());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 4, "both held turns, the current wake, and its follower: {prompts:?}");
    assert!(prompts[2].contains("the last wait fired"), "{prompts:?}");
    assert!(prompts[3].contains("follow the current wake"), "{prompts:?}");
    assert_eq!(log.locked().cancelled, 0);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn only_success_or_observed_work_stamps_a_wait_wake_started() {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest, WaitKind, WaitOutcome, WaitSpec};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    let Some((bus, _)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let stores = crate::tasks::Stores::served(&bus.js, None, &bus.dev).await.unwrap();
    let mut wakes = Vec::new();
    for (text, should_start) in [("silent-cancel", false), ("silent-end", true), ("tools 1 silent-cancel", true)] {
        let assigned = create(&human(), text, |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
        let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
        let thread = ThreadId::generate();
        let request = |change, fence| {
            let op = TaskOp::Change { task: task.clone(), change };
            let mut request = TaskRequest::new(&Requester::Ant(bus.dev.clone()), op);
            request.fence = fence;
            request.thread_id = Some(thread.clone());
            request
        };
        let start = TaskChange::AttemptStarted {
            ant: bus.dev.clone(),
            thread: thread.clone(),
            machine: "m".parse().unwrap(),
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        };
        let (_, fence) = applied(keeping.ask(&request(start, None)).await.unwrap());
        let deadline = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
        let wait = WaitSpec { review_target: None, kind: WaitKind::Time, on: None, deadline };
        applied(keeping.ask(&request(TaskChange::WaitSet { wait }, Some(fence))).await.unwrap());
        let fire = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
        applied(keeping.ask(&request(fire, Some(fence))).await.unwrap());
        let id = stores.last(&task).await.unwrap().unwrap().wait.unwrap().wake_id(&task);
        let envelope = Envelope::on_thread(thread, bus.dev.clone(), bus.dev.clone(), text)
            .woken_by(crate::provider::ANTS)
            .waking(id.clone());
        let seq = bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();
        wakes.push((id, seq, should_start));
    }
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(wakes.last().unwrap().1).await;
        for (id, _, should_start) in &wakes {
            if *should_start {
                let record = until_wake_started(&progress, id).await;
                assert!(record.admitted_at.is_some());
            }
        }
        tokio::time::sleep(QUIET).await;
        let cancelled = progress.get(&wakes[0].0).await.unwrap().unwrap();
        assert!(cancelled.admitted_at.is_some() && cancelled.started_at.is_none());
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
}

/// Ants' start wake of a task's attempt on a thread the task records as started in #ops: the prompt tells that the
/// answer goes there, and the answer is posted on that thread of #ops, the ant its creator, not left on the thread.
#[tokio::test]
async fn the_answer_to_the_wake_of_a_task_s_thread_started_in_a_channel_is_posted_there() {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    let Some((bus, _)) = Bus::start().await else { return };
    with_board(&bus.js).await;
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let stores = crate::tasks::Stores::open(&bus.js, None).await.unwrap();
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.channel = Some(ops.clone());
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let assigned = create(&human(), "Fix the build", |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let started = TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: thread.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: Some(ops.clone()),
        focus_seq: None,
    };
    let change = TaskOp::Change { task: task.clone(), change: started };
    let (_, fence) = applied(keeping.ask(&TaskRequest::new(&Requester::Ant(bus.dev.clone()), change)).await.unwrap());
    let envelope = Envelope::on_thread(thread.clone(), bus.dev.clone(), bus.dev.clone(), "the attempt starts")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&task, fence));
    bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let post = next_post(&mut posts).await;
        assert_eq!((&post.channel, &post.thread_id), (&ops, &thread));
        assert_eq!(post.creator.as_ref(), Some(&bus.dev));
        assert!(post.text.contains("the attempt starts"), "{}", post.text);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert!(prompts[0].contains(&crate::channel::task_note(&ops, &thread)), "{prompts:?}");
    assert_eq!(bus.unacked().await, 0);
}

pub(super) async fn task_channel_attempt(
    bus: &Bus,
    channel: Option<&ChannelId>,
) -> (ants_proto::TaskId, ThreadId, u64) {
    use ants_proto::{Assignee, Requester, TaskChange, TaskOp, TaskRequest};

    use crate::tasks::keeper::tests::{applied, create, human, with_board};

    with_board(&bus.js).await;
    let stores = crate::tasks::Stores::open(&bus.js, None).await.unwrap();
    if let Some(channel) = channel {
        let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
        board.channel = Some(channel.clone());
        stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    }
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let assigned = create(&human(), "Fix the build", |d| d.assignee = Some(Assignee::Ant { ant: bus.dev.clone() }));
    let (task, _) = applied(keeping.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let change = TaskChange::AttemptStarted {
        ant: bus.dev.clone(),
        thread: thread.clone(),
        machine: "m".parse().unwrap(),
        trails: Default::default(),
        channel: channel.cloned(),
        focus_seq: None,
    };
    let change = TaskOp::Change { task: task.clone(), change };
    let (_, fence) = applied(keeping.ask(&TaskRequest::new(&Requester::Ant(bus.dev.clone()), change)).await.unwrap());
    (task, thread, fence)
}

#[tokio::test]
async fn a_standalone_forge_notice_on_a_live_task_channel_posts_its_answer_and_notifies_a_human_mention() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (ops, mut posts) = bus.channel("ops", &["dev-a", "human"]).await;
    let (_, thread, _) = task_channel_attempt(&bus, Some(&ops)).await;
    let keeper = UserId::keeper();
    let mut to_keeper = bus.client.subscribe(subject::inbox_of(&keeper)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (_, seq) = bus.send_from(keeper, &thread, "@human the pull is ready").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let post = next_post(&mut posts).await;
        assert_eq!((&post.channel, &post.thread_id, post.creator.as_ref()), (&ops, &thread, Some(&bus.dev)));
        assert!(post.mentions(&ants_test_support::human()));
        assert!(post.text.contains("@human the pull is ready"), "{}", post.text);
        assert!(post.text.contains(&crate::channel::task_note(&ops, &thread)), "{}", post.text);
        bus.until_acked(seq).await;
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
        assert!(timeout(QUIET, posts.next()).await.is_err());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompts.len(), 1);
    assert!(timeout(QUIET, to_keeper.next()).await.is_err());
}

#[tokio::test]
async fn a_forge_notice_starting_a_task_turn_posts_to_its_channel_but_another_thread_stays_unowned() {
    use ants_proto::{
        NoReplyWhy, Requester, TaskChange, TaskOp, TaskRequest, TimelineEntry, WaitKind, WaitOutcome, WaitSpec,
    };

    use crate::tasks::keeper::tests::applied;

    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (ops, mut posts) = bus.channel("ops", &["dev-a", "human"]).await;
    let (task, thread, fence) = task_channel_attempt(&bus, Some(&ops)).await;
    let keeping = crate::tasks::keeper::Keeping::local(bus.client.clone(), bus.js.clone(), None);
    let change = |change| {
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = Some(fence);
        request.thread_id = Some(thread.clone());
        request
    };
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Time,
        on: None,
        deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(1),
    };
    applied(keeping.ask(&change(TaskChange::WaitSet { wait })).await.unwrap());
    let keeper = UserId::keeper();
    let mut to_keeper = bus.client.subscribe(subject::inbox_of(&keeper)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (_, seq) = bus.send_from(keeper.clone(), &thread, "@human the forge changed").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let post = next_post(&mut posts).await;
        assert_eq!((&post.channel, &post.thread_id, &post.from), (&ops, &thread, &bus.dev));
        assert_eq!(post.creator.as_ref(), Some(&bus.dev));
        assert!(post.mentions.contains(&ants_test_support::human()), "{post:?}");
        assert!(post.text.contains("the forge changed"), "{}", post.text);
        bus.until_acked(seq).await;
        let mention = next_envelope(&mut to_human).await;
        assert_eq!(mention.mention.as_ref().map(|mention| mention.post), Some(post.id));
        assert!(log.locked().prompts[0].contains(&crate::channel::task_note(&ops, &thread)));

        let fire = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
        applied(keeping.ask(&change(fire)).await.unwrap());
        let (_, seq) = bus.send_from(keeper.clone(), &thread, "the wait fired").await;
        let post = next_post(&mut posts).await;
        assert_eq!((&post.channel, &post.thread_id), (&ops, &thread));
        assert!(post.text.contains("the wait fired"), "{}", post.text);
        assert!(log.locked().prompts[1].contains(&crate::channel::task_note(&ops, &thread)));
        bus.until_acked(seq).await;

        let other = ThreadId::generate();
        let (outside, seq) = bus.send_from(keeper, &other, "outside the task").await;
        let (message, entry) = no_reply_on(&bus, &other).await;
        assert_eq!(message, outside.id);
        assert!(matches!(entry, TimelineEntry::NoReply { why: NoReplyWhy::Unowned, .. }), "{entry:?}");
        bus.until_acked(seq).await;
        assert!(!log.locked().prompts[2].contains(&crate::channel::task_note(&ops, &thread)));
        assert!(timeout(Duration::from_millis(200), to_keeper.next()).await.is_err(), "nothing goes to keeper");
        assert!(timeout(Duration::from_millis(200), to_human.next()).await.is_err(), "no direct answer to human");
        assert!(timeout(Duration::from_millis(200), posts.next()).await.is_err(), "no post outside the task");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}
