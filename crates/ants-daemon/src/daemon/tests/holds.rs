//! Messages held while the harness is signed out, limited or failing to start, and the fallbacks answering meanwhile.

use super::*;

#[tokio::test]
async fn messages_wait_unspent_while_the_harness_is_signed_out() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.signed_out = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let mut statuses = bus.client.subscribe(subject::status_of(&bus.dev)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (_, seq) = bus.send(&t1, "a").await;
    bus.send(&t1, "b").await;
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let signed_out = |notice: &Envelope| {
        assert_eq!(notice.from, bus.dev);
        assert!(notice.text.contains("harness test on") && notice.text.contains("is not signed in"), "{notice:?}");
        assert!(notice.text.contains("Sign test in on"), "{}", notice.text);
    };
    let check = async {
        let notice = next_envelope(&mut replies).await;
        signed_out(&notice);
        assert!([&t1, &t2].contains(&&notice.thread_id));
        loop {
            let msg = timeout(WAIT, statuses.next()).await.expect("no signed_out state").unwrap();
            let event: StatusEvent = serde_json::from_slice(&msg.payload).unwrap();
            if event.update == (StatusUpdate::State { state: State::SignedOut }) {
                break;
            }
        }
        let shown = bus.workload.signed_out().expect("the colony shows the harness signed out");
        assert_eq!(shown.sign_in, None, "the test harness names no sign-in command");
        // Several checks of the harness pass, telling nobody again and spending no attempt.
        let starts = log.locked().starts;
        until("checks of the harness", || log.locked().starts >= starts + 3).await;
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "told once");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);
        assert_eq!(log.locked().prompted, 0);

        log.locked().knobs.signed_out = false;
        let mut answered = vec![next_reply(&mut replies).await, next_reply(&mut replies).await];
        answered.push(next_reply(&mut replies).await);
        answered.sort_by_key(|(_, text)| text.clone());
        let expected = [(t1.clone(), "a"), (t1.clone(), "b"), (t2.clone(), "c")].map(|(t, s)| (t, s.to_owned()));
        assert_eq!(answered, expected, "answered unwarned: no attempt started");
        assert_eq!(bus.workload.signed_out(), None, "signed in again: the colony no longer shows it");

        // Signed out again once it worked: a live harness turns the prompt away, and a human is told again.
        log.locked().knobs.signed_out = true;
        bus.send(&t1, "d").await;
        signed_out(&next_envelope(&mut replies).await);
        assert!(bus.workload.signed_out().is_some_and(|s| s.since > shown.since), "a new signed-out period");
        log.locked().knobs.signed_out = false;
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "d".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let mut answered = log.locked().answered.clone();
    answered.sort();
    assert_eq!(answered, ["a", "b", "c", "d"]);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_fallback_answers_while_the_harness_is_signed_out() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let (spare, spare_log, _) = fake::launch();
    let spare = spare.named("spare");
    log.locked().knobs.signed_out = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE).with_fallbacks(vec![("spare".to_owned(), spare)]);
    let thread = ThreadId::generate();
    let (_, seq) = bus.send(&thread, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert!(notice.text.contains("cannot answer with its own harness: harness test on"), "{}", notice.text);
        assert!(notice.text.contains("go to its fallback spare meanwhile, and back to the harness test"), "{notice:?}");
        let reply = next_envelope(&mut replies).await;
        assert_eq!(reply.thread_id, thread);
        assert!(
            reply.text.ends_with("a\n\n[ants] Answered by fallback spare, harness test being signed out."),
            "{reply:?}"
        );
        let shown = bus.workload.fallback().expect("the colony shows the fallback");
        assert_eq!(shown.name, "spare");
        assert!(bus.workload.signed_out().is_some(), "the harness itself is still signed out");
        bus.until_acked(seq).await;

        // The fallback turned away too: the message waits, the owner told once, until one answers.
        let mut passed_over = async |text: &str| {
            spare_log.locked().knobs.signed_out = true;
            bus.send(&thread, text).await;
            let notice = next_envelope(&mut replies).await;
            assert_eq!(notice.thread_id, thread);
            assert!(
                notice
                    .text
                    .starts_with("[ants] dev-a cannot answer with a fallback either: fallback spare is signed out"),
                "{}",
                notice.text
            );
            assert!(notice.text.contains("until harness test, signed out, answers again or a fallback"), "{notice:?}");
            let starts = spare_log.locked().starts;
            until("the fallback tried again", || spare_log.locked().starts > starts).await;
            assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "told once");
            spare_log.locked().knobs.signed_out = false;
            let reply = next_envelope(&mut replies).await;
            assert!(reply.text.contains(&format!("{text}\n\n[ants] Answered by fallback spare")), "{reply:?}");
        };
        passed_over("b").await;
        assert_eq!(bus.workload.fallback().map(|f| f.since), Some(shown.since), "the same outage");
        passed_over("b2").await;

        // Signed in again: the thread goes back to the ant's own harness, rebuilt from its history.
        log.locked().knobs.signed_out = false;
        until("the fallback stood down", || bus.workload.fallback().is_none()).await;
        bus.send(&thread, "c").await;
        let reply = next_envelope(&mut replies).await;
        assert!(reply.text.ends_with("\nc"), "answered by the ant's own harness, with no footer: {reply:?}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(spare_log.locked().answered, ["a", "b", "b2"]);
    let answered = log.locked().answered.clone();
    let [rebuilt] = answered.as_slice() else { panic!("{answered:?}") };
    assert!(rebuilt.contains("ran in another harness") && rebuilt.ends_with('c'), "{rebuilt}");
    assert!(log.locked().loaded.is_empty(), "the fallback's session is not loaded in another harness");
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn messages_wait_unspent_while_the_harness_keeps_failing_to_start() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.broken = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let (_, seq) = bus.send(&t1, "a").await;
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // Failures on both threads open the breaker before either message runs out of attempts.
        let notice = next_envelope(&mut replies).await;
        assert_eq!(notice.from, bus.dev);
        assert!(notice.text.contains("ants harness check --harness test"), "{}", notice.text);
        let escalation = notice.escalation.as_ref().expect("pushed as an escalation");
        assert_eq!((escalation.reason, escalation.level), (EscalationReason::Harness, 0));
        let shown = bus.workload.failing().expect("the colony shows the harness failing");
        assert!(shown.error.contains("broken install"), "{}", shown.error);
        let redelivered = bus.consumer().await.num_redelivered;
        assert!(redelivered < 3, "{redelivered}");
        // Several checks of the harness fail, telling nobody again and spending no attempt.
        let starts = log.locked().starts;
        until("checks of the harness", || log.locked().starts >= starts + 3).await;
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "told once");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, redelivered);
        assert!(bus.workload.failing().is_some_and(|f| f.since == shown.since), "the same failing period");

        log.locked().knobs.broken = false;
        let mut answered = vec![next_reply(&mut replies).await, next_reply(&mut replies).await];
        answered.sort_by_key(|(_, text)| text.clone());
        assert_eq!(answered, [(t1.clone(), "a".to_owned()), (t2.clone(), "c".to_owned())]);
        assert_eq!(bus.workload.failing(), None, "started again: the colony no longer shows it");

        // Once messages get through, a lone failure is tried again as before, holding nothing.
        log.locked().knobs.broken = true;
        let t3 = ThreadId::generate();
        let starts = log.locked().starts;
        bus.send(&t3, "d").await;
        until("a failed start", || log.locked().starts > starts).await;
        log.locked().knobs.broken = false;
        assert_eq!(next_reply(&mut replies).await, (t3.clone(), "d".to_owned()));
        assert_eq!(bus.workload.failing(), None);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let mut answered = log.locked().answered.clone();
    answered.sort();
    assert_eq!(answered, ["a", "c", "d"]);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn messages_wait_unspent_while_the_daemon_is_out_of_open_files() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.broken_with = Some("Too many open files (os error 24)".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let (_, seq) = bus.send(&t1, "a").await;
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // Far more failed starts than open the breaker or spend every attempt.
        until("starts tried again", || log.locked().starts >= MAX_DELIVER as usize * 2).await;
        // Each backoff clears the hold until the next start meets it again.
        let mut shown = None;
        eventually_every(Duration::from_millis(10), WAIT, "the colony shows the hold", async || {
            shown = bus.workload.limited();
            shown.is_some()
        })
        .await;
        let shown = shown.unwrap();
        assert_eq!(shown.kind, LimitKind::OpenFiles);
        assert_eq!(bus.workload.failing(), None, "no harness breaker opens");
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "the hold tells nobody");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);

        log.locked().knobs.broken_with = None;
        let mut answered = vec![next_reply(&mut replies).await, next_reply(&mut replies).await];
        answered.sort_by_key(|(_, text)| text.clone());
        assert_eq!(answered, [(t1.clone(), "a".to_owned()), (t2.clone(), "c".to_owned())]);
        until("the hold cleared", || bus.workload.limited().is_none()).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn messages_wait_unspent_through_a_provider_rate_limit() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.limited = Some("API Error: 429 Too Many Requests, retry after 0.2s".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let (_, seq) = bus.send(&t1, "a").await;
    bus.send(&t1, "b").await;
    bus.send(&t2, "c").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("prompts tried again", || log.locked().prompted >= 4).await;
        // Each backoff clears the limit until the next try meets it again.
        let mut shown = None;
        eventually_every(Duration::from_millis(10), WAIT, "the colony shows the limit", async || {
            shown = bus.workload.limited();
            shown.is_some()
        })
        .await;
        let shown = shown.unwrap();
        assert_eq!(shown.kind, LimitKind::RateLimit);
        assert!(shown.until > shown.since);
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "a rate limit tells nobody");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);

        log.locked().knobs.limited = None;
        let mut answered = vec![next_reply(&mut replies).await, next_reply(&mut replies).await];
        answered.push(next_reply(&mut replies).await);
        answered.sort_by_key(|(_, text)| text.clone());
        let expected = [(t1.clone(), "a"), (t1.clone(), "b"), (t2.clone(), "c")].map(|(t, s)| (t, s.to_owned()));
        assert_eq!(answered, expected, "answered unwarned: no attempt started");
        until("the limit cleared", || bus.workload.limited().is_none()).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn an_exhausted_quota_is_told_once_and_spends_no_attempt() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    // Copilot CLI's reply when the provider turns the prompt away, which is no answer.
    let error = "Error: Failed to get response from the AI model; retried 5 times (total retry wait time: 56.70 \
                     seconds) Last error: 429 You exceeded your current quota, please check your plan and billing \
                     details.";
    {
        let mut faked = log.locked();
        (faked.knobs.limited, faked.knobs.limited_reply) = (Some(error.to_owned()), true);
    }
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let (_, seq) = bus.send(&thread, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!(notice.thread_id, thread);
        assert!(notice.text.contains("harness test on") && notice.text.contains("out of quota"), "{notice:?}");
        assert!(notice.text.contains("spending no attempts"), "{}", notice.text);
        // Each backoff clears the limit until the next try meets it again.
        until("the colony shows the quota", || bus.workload.limited().is_some_and(|l| l.kind == LimitKind::Quota))
            .await;
        until("prompts tried again", || log.locked().prompted >= 3).await;
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "told once");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);

        log.locked().knobs.limited = None;
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), "a".to_owned()));
        until("the limit cleared", || bus.workload.limited().is_none()).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["a"]);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

/// What of the hub a failed handling is held for: the error of a publish that found no responders on the stream.
mod hub {
    use async_nats::jetstream::context::{PublishError, PublishErrorKind};

    use super::*;
    use crate::daemon::holds::{Stall, Stalled};

    const SETTLES: Duration = Duration::from_secs(5);

    fn no_stream() -> anyhow::Error {
        anyhow::Error::new(PublishError::new(PublishErrorKind::StreamNotFound)).context("marking the message")
    }

    /// A publish finding no stream while JetStream answers, with no outage before, is a failure like any other.
    #[tokio::test(start_paused = true)]
    async fn a_stream_missing_though_the_hub_answers_is_no_stall() {
        let stall = Stall::default();
        assert_eq!(stall.of(&no_stream(), SETTLES, async || true).await, None);
    }

    /// The same, soon after a handling found the hub out of reach, as when the leaf node's uplink is just back and
    /// does not carry the publish yet: the hub is out of reach still. Past a moment it is a failure again.
    #[tokio::test(start_paused = true)]
    async fn a_stream_missing_soon_after_an_outage_is_the_hub_out_of_reach() {
        let stall = Stall::default();
        let down = no_stream();
        assert_eq!(stall.of(&down, SETTLES, async || false).await, Some(Stalled::OutOfReach));
        tokio::time::advance(SETTLES - Duration::from_millis(1)).await;
        assert_eq!(stall.of(&no_stream(), SETTLES, async || true).await, Some(Stalled::OutOfReach));
        // The stall held for it does not renew the moment: only an outage found does.
        tokio::time::advance(Duration::from_millis(2)).await;
        assert_eq!(stall.of(&no_stream(), SETTLES, async || true).await, None);
    }

    /// An error that is not a publish finding no responders is no stall of the hub after an outage either.
    #[tokio::test(start_paused = true)]
    async fn only_a_publish_without_responders_follows_an_outage() {
        let stall = Stall::default();
        assert_eq!(stall.of(&no_stream(), SETTLES, async || false).await, Some(Stalled::OutOfReach));
        assert_eq!(stall.of(&anyhow::anyhow!("a harness failed"), SETTLES, async || true).await, None);
    }
}

#[tokio::test]
async fn a_model_the_provider_says_is_unavailable_holds_the_messages_without_spending_an_attempt() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    log.locked().knobs.limited = Some("Execution failed: Model \"claude-opus-5.5\" is not available.".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let (_, seq) = bus.send(&thread, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!(notice.thread_id, thread);
        assert_eq!(notice.notice, Some(NoticeKind::ModelUnavailable));
        assert!(notice.text.contains("held for its model") && notice.escalation.is_none(), "{}", notice.text);
        assert!(notice.text.contains("spending no attempts"), "{}", notice.text);
        until("prompts tried again", || log.locked().prompted >= 3).await;
        // Each backoff clears the limit until the next try meets it again.
        until("the colony shows the model not available", || {
            bus.workload.limited().is_some_and(|l| l.kind == LimitKind::ModelUnavailable)
        })
        .await;
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "told once");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0, "no delivery is spent");

        log.locked().knobs.limited = None;
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), "a".to_owned()));
        until("the hold cleared", || bus.workload.limited().is_none()).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["a"]);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_model_unavailable_past_its_limit_is_escalated_once() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.model_escalate_after = Duration::from_millis(500);
    let (launch, log, _) = fake::launch();
    log.locked().knobs.limited = Some("Execution failed: Model \"claude-opus-5.5\" is not available.".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let (_, seq) = bus.send(&thread, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let told = next_envelope(&mut replies).await;
        assert!(told.escalation.is_none(), "the first notice only says so on the thread");
        let escalated = next_envelope(&mut replies).await;
        assert_eq!(escalated.notice, Some(NoticeKind::ModelUnavailable));
        let escalation = escalated.escalation.as_ref().expect("a level-0 escalation");
        assert_eq!((escalation.reason, escalation.level), (EscalationReason::Harness, 0));
        assert!(escalated.text.contains("has been held for its model"), "{}", escalated.text);
        let prompted = log.locked().prompted;
        until("more tries", || log.locked().prompted >= prompted + 3).await;
        assert!(timeout(Duration::from_millis(300), replies.next()).await.is_err(), "escalated once");
        bus.until_unmarked(seq).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);

        log.locked().knobs.limited = None;
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), "a".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_model_outage_routes_to_a_fallback_then_holds_when_it_turns_away() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    // Keep both deliveries in one outage even when rebuilding the thread takes longer than 100 ms.
    bus.model_backoff = ratelimit::Backoff { first: Duration::from_secs(2), max: Duration::from_secs(2) };
    let (launch, log, _) = fake::launch();
    let (spare, spare_log, _) = fake::launch();
    log.locked().knobs.limited = Some("Execution failed: Model \"claude-opus-5.5\" is not available.".to_owned());
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE)
        .with_fallbacks(vec![("spare".to_owned(), spare.named("spare"))]);
    let thread = ThreadId::generate();
    let (_, seq) = bus.send(&thread, "a").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!(notice.notice, Some(NoticeKind::ModelUnavailable));
        assert!(notice.text.contains("go to its fallback spare meanwhile"), "{notice:?}");
        let reply = next_envelope(&mut replies).await;
        assert!(reply.text.contains("Answered by fallback spare, harness test being without its model."), "{reply:?}");
        bus.until_acked(seq).await;

        spare_log.locked().knobs.signed_out = true;
        let (_, held) = bus.send(&thread, "b").await;
        assert_eq!(next_envelope(&mut replies).await.notice, Some(NoticeKind::NoFallback));
        bus.until_unmarked(held).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);
        log.locked().knobs.limited = None;
        let (answered, text) = next_reply(&mut replies).await;
        assert_eq!(answered, thread);
        assert!(text.ends_with("\n[ants message from human]\nb"), "{text}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
}

#[test]
fn dispatch_during_a_model_outage_depends_on_the_fallbacks_still_up() {
    use crate::daemon::holds::Holds;
    use crate::limits::ratelimit::{BACKOFFS, Limited};
    use crate::tasks::dispatch::{Fallbacks, Held, Hold};

    let holds = Holds::default();
    let hit = |kind| {
        let limited = Limited { kind, harness: "test".into(), retry_after: None, detail: String::new() };
        holds.throttle.hit(&limited, &BACKOFFS);
    };
    let dispatch = || holds.task_hold(2, |i| i == 1);
    let limited = |fallbacks| Hold { held: Some(Held::Limited), fallbacks };
    hit(LimitKind::ModelUnavailable);
    assert_eq!(holds.task_hold(0, |_| false), limited(Fallbacks::Down));
    assert_eq!(dispatch(), limited(Fallbacks::Gating));
    let until = tokio::time::Instant::now() + Duration::from_mins(1);
    holds.failover.down(1, until);
    assert_eq!(dispatch(), limited(Fallbacks::Plain));
    holds.failover.down(0, until);
    assert_eq!(dispatch(), limited(Fallbacks::Down));
}

#[tokio::test(start_paused = true)]
async fn blocking_limits_and_fallback_outages_expire_independently() {
    use crate::daemon::holds::Holds;
    use crate::limits::ratelimit::{BACKOFFS, Limited};
    use crate::tasks::dispatch::{Fallbacks, Held, Hold};

    for blocking in [LimitKind::RateLimit, LimitKind::OpenFiles] {
        for outage in [LimitKind::ModelUnavailable, LimitKind::Quota] {
            for (first, second) in [(blocking, outage), (outage, blocking)] {
                for blocking_hint in [None, Some(Duration::from_mins(5))] {
                    let holds = Holds::default();
                    let hit = |kind| {
                        let retry_after = if kind == blocking { blocking_hint } else { None };
                        let limited = Limited { kind, harness: "test".into(), retry_after, detail: String::new() };
                        holds.throttle.hit(&limited, &BACKOFFS)
                    };
                    let dispatch = || holds.task_hold(2, |i| i == 1);
                    let held = |fallbacks| Hold { held: Some(Held::Limited), fallbacks };
                    let start = tokio::time::Instant::now();
                    hit(first);
                    let mixed = hit(second);
                    assert_eq!(mixed.shown.kind, blocking);
                    if second == outage {
                        assert_eq!(
                            mixed.reported_until > mixed.shown.until,
                            blocking_hint.is_none() || outage == LimitKind::Quota
                        );
                    }
                    let blocking_until = start + blocking_hint.unwrap_or(BACKOFFS.rate_limit.first);
                    let outage_until =
                        start + if outage == LimitKind::Quota { BACKOFFS.quota.first } else { BACKOFFS.model.first };
                    assert_eq!(holds.throttle.until(), Some(blocking_until.min(outage_until)));
                    assert!(holds.throttle.blocks_fallbacks(), "the inbox holds messages");
                    assert_eq!(holds.throttle.outage(), None);
                    assert_eq!(dispatch(), held(Fallbacks::Down));

                    if outage_until < blocking_until {
                        tokio::time::sleep_until(outage_until).await;
                        assert_eq!(holds.throttle.lift().unwrap().kind, blocking);
                        assert_eq!(dispatch(), held(Fallbacks::Down));
                    }
                    tokio::time::sleep_until(blocking_until).await;
                    let remaining = holds.throttle.lift();
                    assert!(!holds.throttle.blocks_fallbacks());
                    if blocking_until < outage_until {
                        assert_eq!(remaining.unwrap().kind, outage);
                        assert!(holds.throttle.outage().is_some(), "the inbox can use a fallback");
                        assert_eq!(dispatch(), held(Fallbacks::Gating));
                        holds.failover.down(1, outage_until);
                        assert_eq!(dispatch(), held(Fallbacks::Plain));
                        tokio::time::sleep_until(outage_until).await;
                        assert!(holds.throttle.lift().is_none());
                    } else {
                        assert!(remaining.is_none());
                    }
                    assert_eq!(holds.throttle.outage(), None);
                    assert_eq!(dispatch(), Hold::default());
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn quota_and_model_outages_keep_their_deadlines_in_both_orders() {
    use crate::limits::ratelimit::{BACKOFFS, Limited, Throttle};

    for (first, second) in
        [(LimitKind::Quota, LimitKind::ModelUnavailable), (LimitKind::ModelUnavailable, LimitKind::Quota)]
    {
        let throttle = Throttle::default();
        let now = tokio::time::Instant::now();
        for kind in [first, second] {
            let limited = Limited { kind, harness: "test".into(), retry_after: None, detail: String::new() };
            let hold = throttle.hit(&limited, &BACKOFFS);
            if kind == second {
                assert_eq!(hold.shown.kind, LimitKind::Quota);
            }
        }
        assert_eq!(throttle.until(), Some(now + BACKOFFS.model.first));
        tokio::time::sleep_until(throttle.until().unwrap()).await;
        assert_eq!(throttle.lift().unwrap().kind, LimitKind::Quota);
        assert_eq!(throttle.outage(), Some("out of quota"));
        assert_eq!(throttle.until(), Some(now + BACKOFFS.quota.first));
        tokio::time::sleep_until(throttle.until().unwrap()).await;
        assert!(throttle.lift().is_none());
        assert!(!throttle.is_held());
    }
}

#[tokio::test]
async fn a_late_rate_limit_wakes_the_inbox_before_a_quota_wait_ends() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.rate_backoff = ratelimit::Backoff { first: Duration::from_secs(1), max: Duration::from_secs(1) };
    bus.quota_backoff = ratelimit::Backoff { first: Duration::from_secs(12), max: Duration::from_secs(12) };
    let (launch, log, release) = fake::launch();
    let (spare, _, spare_gate) = fake::launch();
    spare_gate.add_permits(1);
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE)
        .with_fallbacks(vec![("spare".to_owned(), spare.named("spare"))]);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let held = ThreadId::generate();
        bus.send(&held, "hold the prompt that will hit the rate limit").await;
        until("the primary has a prompt in flight", || log.locked().prompted == 1).await;

        log.locked().knobs.limited = Some("Error: insufficient_quota".into());
        let quota = ThreadId::generate();
        bus.send(&quota, "find the primary's quota exhausted").await;
        assert_eq!(next_envelope(&mut replies).await.notice, Some(NoticeKind::Quota));
        let reply = next_envelope(&mut replies).await;
        assert_eq!(reply.thread_id, quota);
        assert!(reply.text.contains("Answered by fallback spare"), "{reply:?}");
        assert!(bus.workload.limited().is_some_and(|l| l.kind == LimitKind::Quota));

        log.locked().knobs.held_error = Some("API Error: 429 Too Many Requests".into());
        release.add_permits(1);
        until("the inbox is rate limited", || bus.workload.limited().is_some_and(|l| l.kind == LimitKind::RateLimit))
            .await;
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err());
        let reply = timeout(Duration::from_secs(3), next_envelope(&mut replies)).await.unwrap();
        assert_eq!(reply.thread_id, held);
        assert!(reply.text.contains("Answered by fallback spare, harness test being out of quota."), "{reply:?}");
        assert!(bus.workload.limited().is_some_and(|l| l.kind == LimitKind::Quota));
        assert_eq!(log.locked().prompted, 2);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_message_whose_worktree_keeps_failing_waits_unspent_and_its_owner_is_told() {
    let Some(repo) = crate::test_support::repo("daemon-worktree-fails") else { return };
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let home = repo.parent().unwrap().join("home");
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    // The thread's branch checked out in the repository: its worktree cannot be made.
    crate::test_support::run(&repo, &["switch", "--quiet", "--create", &format!("ants/dev-a/{t1}")]);
    let (launch, log, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let (_, seq) = bus.send(&t1, "a").await;
    bus.send(&t1, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // Failed as often as would have spent every delivery, the message waits, and its owner is told once.
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &t1), "{notice:?}");
        let told = format!("could not make the git worktree of this thread on test-machine {} times", MAX_DELIVER);
        assert!(notice.text.contains(&told), "{}", notice.text);
        let remaining = format!(
            "after {} more failures each further one spends",
            crate::daemon::holds::WORKTREE_HOLDS - MAX_DELIVER as u32
        );
        assert!(notice.text.contains(&remaining), "{}", notice.text);
        assert_eq!(bus.consumer().await.num_redelivered, 0, "no delivery spent");
        bus.until_unmarked(seq).await;
        // Another thread goes on meanwhile.
        bus.send(&t2, "c").await;
        assert_eq!(next_reply(&mut replies).await, (t2.clone(), "c".to_owned()));
        assert!(timeout(Duration::from_millis(500), replies.next()).await.is_err(), "told once");

        crate::test_support::run(&repo, &["switch", "--quiet", "main"]);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "a".to_owned()), "answered unwarned");
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["c", "a", "b"]);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_full_disk_holds_worktree_messages_and_escalation_answers_without_a_dead_letter_loop() {
    use std::os::unix::fs::PermissionsExt as _;
    let Some(repo) = crate::test_support::repo("daemon-worktree-full-disk") else { return };
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(10);
    let home = repo.parent().unwrap().join("home");
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let lead: UserId = "dev-b".parse().unwrap();
    let mut to_lead = bus.client.subscribe(subject::inbox_of(&lead)).await.unwrap();
    bus.client.flush().await.unwrap();
    let failures = repo.parent().unwrap().join("failures");
    let hook = repo.join(".git/hooks/post-checkout");
    std::fs::write(
        &hook,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$PWD\" >> '{}'\nprintf 'partial checkout\\n' > partial\n\
             echo 'fatal: unable to write: No space left on device' >&2\nexit 1\n",
            failures.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (launch, log, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let (_, first) = bus.send(&t1, "first").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &t1));
        assert!(notice.text.contains("No space left on device"), "{}", notice.text);
        assert!(notice.text.contains("without spending attempts"), "{}", notice.text);
        assert!(notice.text.contains("Free disk space"), "{}", notice.text);
        bus.until_unmarked(first).await;
        let first_path = home.join("worktrees").join(t1.as_str());
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "the failed checkout removed its partial directory",
            async || !first_path.exists(),
        )
        .await;
        assert!(!repo.join(".git/worktrees").join(t1.as_str()).exists(), "no failed registration remains");

        let (_, second) = bus.send(&t2, "second").await;
        let escalation = ants_proto::Escalation {
            leader: lead.clone(),
            visited: vec![bus.dev.clone(), lead.clone()],
            level: 1,
            ..ants_proto::Escalation::new(bus.dev.clone(), t1.clone(), EscalationReason::DeadLetter)
        };
        let answer = Envelope::on_thread(t1.clone(), lead.clone(), bus.dev.clone(), "lead's answer")
            .with_escalation(Some(escalation));
        let answer_seq = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
        let count = |thread: &ThreadId| {
            std::fs::read_to_string(&failures)
                .unwrap_or_default()
                .lines()
                .filter(|line| line.contains(thread.as_str()))
                .count()
        };
        eventually_every(
            Duration::from_millis(20),
            WAIT,
            "past the ordinary worktree grace on the first message",
            async || count(&t1) >= (crate::daemon::holds::WORKTREE_HOLDS as usize + 2) * 2 && count(&t2) >= 2,
        )
        .await;
        assert_eq!(bus.consumer().await.num_redelivered, 0, "held messages spend no deliveries");
        assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "the host failure is not escalated per message");
        assert!(timeout(Duration::from_millis(100), replies.next()).await.is_err(), "one notice across threads");
        assert!(timeout(Duration::from_millis(100), to_lead.next()).await.is_err(), "no escalation reply loop");
        let second_path = home.join("worktrees").join(t2.as_str());
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "the second failed checkout removed its partial directory",
            async || !second_path.exists(),
        )
        .await;

        std::fs::remove_file(&hook).unwrap();
        let (human_replies, lead_reply) = tokio::join!(
            async { [next_reply(&mut replies).await, next_reply(&mut replies).await] },
            next_reply(&mut to_lead)
        );
        assert_eq!(lead_reply, (t1.clone(), "lead's answer".to_owned()));
        let mut got = human_replies;
        got.sort_by_key(|(_, text)| text.clone());
        assert_eq!(got, [(t1.clone(), "first".to_owned()), (t2.clone(), "second".to_owned())]);
        for seq in [first, second, answer_seq] {
            bus.until_acked(seq).await;
        }
        assert!(dead::list(&bus.stream).await.unwrap().is_empty());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(log.locked().answered.contains(&"lead's answer".to_owned()));
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_full_disk_holds_worktree_escalation_answers_without_dead_letters_or_repeated_notices() {
    use std::os::unix::fs::PermissionsExt as _;

    let Some(repo) = crate::test_support::repo("daemon-worktree-disk-full") else { return };
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(20);
    let home = repo.parent().unwrap().join("home");
    let [lead] = ants(["lead"]);
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let (launch, log, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let kept = worktrees.checkout(&t2).await.unwrap().cwd;
    std::fs::write(kept.join("keep"), "unrelated work").unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let marker = repo.parent().unwrap().join("failed");
    let hook = repo.join(".git/hooks/post-checkout");
    let script = format!(
        "#!/bin/sh\nmkdir -p partial; echo checkout > partial/file\nprintf 'failed\\n' >> '{}'\necho 'No space left on device' >&2\nexit 1\n",
        marker.display()
    );
    std::fs::write(&hook, script).unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    let escalation = ants_proto::Escalation::new(bus.dev.clone(), t1.clone(), EscalationReason::DeadLetter);
    let escalation = match escalation.up(std::slice::from_ref(&lead), 3) {
        ants_proto::Hop::Chain { escalation, .. } => *escalation,
        _ => panic!("the lead is in the chain"),
    };
    let mut answer = Envelope::on_thread(t1.clone(), lead.clone(), bus.dev.clone(), "go on");
    answer = answer.with_escalation(Some(escalation));
    let seq = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut to_human).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &t1), "{notice:?}");
        assert!(notice.text.contains("No space left on device"), "{}", notice.text);
        assert!(notice.text.contains("without spending attempts"), "{}", notice.text);
        assert!(notice.escalation.is_none(), "one host notice, not an escalation per answer");
        assert_eq!(bus.stored(&subject::inbox_of(&lead)).await, 0, "no dead-letter escalation");
        let t3 = ThreadId::generate();
        let (_, seq3) = bus.send(&t3, "other failing thread").await;
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "the disk failure outlasts the ordinary checkout limit",
            async || {
                std::fs::read_to_string(&marker).unwrap_or_default().lines().count()
                    >= (crate::daemon::holds::WORKTREE_HOLDS as usize + 2) * 2
            },
        )
        .await;
        assert!(timeout(Duration::from_millis(150), to_human.next()).await.is_err(), "the host is told once");
        assert!(timeout(Duration::from_millis(150), to_lead.next()).await.is_err(), "no loop to the lead");
        assert_eq!(bus.consumer().await.num_redelivered, 0);
        assert!(dead::list(&bus.stream).await.unwrap().is_empty());
        assert_eq!(log.locked().prompted, 0);
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "both failed checkouts have been cleared between retries",
            async || {
                !home.join("worktrees").join(t1.as_str()).exists()
                    && !home.join("worktrees").join(t3.as_str()).exists()
                    && !bus.marked(seq).await
                    && !bus.marked(seq3).await
            },
        )
        .await;
        assert_eq!(std::fs::read_to_string(kept.join("keep")).unwrap(), "unrelated work");
        std::fs::remove_file(&hook).unwrap();
        let reply = next_envelope(&mut to_lead).await;
        assert_eq!((reply.thread_id, reply.in_reply_to), (t1.clone(), Some(answer.id)));
        assert!(reply.escalation.is_none(), "the stuck ant's answer does not escalate again");
        assert_eq!(next_reply(&mut to_human).await, (t3.clone(), "other failing thread".to_owned()));
        bus.until_acked(seq).await;
        bus.until_acked(seq3).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty());
    assert_eq!(bus.unacked().await, 0);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn withdrawing_a_full_disk_hold_keeps_other_holds_and_allows_a_later_outage_notice() {
    use std::os::unix::fs::PermissionsExt as _;

    let Some(repo) = crate::test_support::repo("daemon-worktree-disk-withdrawn") else { return };
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(100);
    let home = repo.parent().unwrap().join("home");
    let (launch, log, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let (first, second, third) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let failures = repo.parent().unwrap().join("failures");
    let hook = repo.join(".git/hooks/post-checkout");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$PWD\" >> '{}'\necho 'No space left on device' >&2\nexit 1\n",
        failures.display()
    );
    let fail = || {
        std::fs::write(&hook, &script).unwrap();
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    };
    let failed = |thread: &ThreadId| {
        std::fs::read_to_string(&failures).unwrap_or_default().lines().any(|line| line.contains(thread.as_str()))
    };
    fail();
    let (withdrawn, seq1) = bus.send(&first, "withdrawn").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &first));
        bus.until_unmarked(seq1).await;
        let (_, seq2) = bus.send(&second, "recovered").await;
        eventually_every(Duration::from_millis(10), WAIT, "the second thread failed on the host", async || {
            failed(&second)
        })
        .await;
        bus.until_unmarked(seq2).await;
        // Let any checkout in flight finish; no retry can start between observing the hold and withdrawing it.
        bus.pause.replace(&crate::pause::Pause::new(true));
        until("the daemon to pause with nothing in hand", || {
            bus.workload.paused().is_some() && bus.workload.handling() == 0
        })
        .await;
        eventually_every(Duration::from_millis(10), WAIT, "the first message is held unspent", async || {
            mark_of(&bus, &withdrawn).await.is_none() && !bus.marked(seq1).await
        })
        .await;
        assert_eq!(
            crate::delivery::attempts::withdraw(
                &bus.markers,
                &bus.dev,
                &withdrawn.id,
                &ants_test_support::human(),
                None
            )
            .await
            .unwrap(),
            None
        );
        bus.pause.replace(&crate::pause::Pause::new(false));
        let withdrawal = next_envelope(&mut replies).await;
        assert_eq!(withdrawal.notice, Some(NoticeKind::Withdrawn));
        assert_eq!(withdrawal.thread_id, first);
        bus.until_acked(seq1).await;
        assert!(
            timeout(Duration::from_millis(120), replies.next()).await.is_err(),
            "the second hold still suppresses notices"
        );
        std::fs::remove_file(&hook).unwrap();
        assert_eq!(next_reply(&mut replies).await, (second.clone(), "recovered".to_owned()));
        bus.until_acked(seq2).await;
        fail();
        let (_, seq3) = bus.send(&third, "new outage").await;
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &third));
        assert!(notice.text.contains("No space left on device"), "{}", notice.text);
        bus.until_unmarked(seq3).await;
        assert_eq!(bus.consumer().await.num_redelivered, 0);
        assert!(dead::list(&bus.stream).await.unwrap().is_empty());
        std::fs::remove_file(&hook).unwrap();
        assert_eq!(next_reply(&mut replies).await, (third.clone(), "new outage".to_owned()));
        bus.until_acked(seq3).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().answered, ["recovered", "new outage"]);
    assert_eq!(bus.unacked().await, 0);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_disk_filling_again_while_the_recovered_thread_still_works_is_told_again() {
    use std::os::unix::fs::PermissionsExt as _;

    let Some(repo) = crate::test_support::repo("daemon-worktree-disk-refilled") else { return };
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(100);
    let home = repo.parent().unwrap().join("home");
    let (launch, log, release) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let (first, second) = (ThreadId::generate(), ThreadId::generate());
    let hook = repo.join(".git/hooks/post-checkout");
    let fail = || {
        std::fs::write(&hook, "#!/bin/sh\necho 'No space left on device' >&2\nexit 1\n").unwrap();
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    };
    fail();
    let (_, seq1) = bus.send(&first, "hold").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        assert_eq!((notice.notice, &notice.thread_id), (Some(NoticeKind::Worktree), &first));
        std::fs::remove_file(&hook).unwrap();
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "the first thread's checkout succeeded and it works",
            async || log.locked().prompted == 1,
        )
        .await;
        fail();
        let (_, seq2) = bus.send(&second, "second").await;
        let told = timeout(Duration::from_secs(3), next_envelope(&mut replies)).await;
        std::fs::remove_file(&hook).unwrap();
        release.add_permits(1);
        for seq in [seq1, seq2] {
            bus.until_acked(seq).await;
        }
        ctrl_c.add_permits(1);
        told
    };
    let (_, told) = tokio::join!(bus.serve(&pool, &ctrl_c), check);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
    let told = told.expect("the second outage is told while the first thread still works");
    assert_eq!((told.notice, &told.thread_id), (Some(NoticeKind::Worktree), &second));
}

#[test]
fn forgetting_one_host_hold_preserves_other_messages_of_the_same_thread() {
    use crate::daemon::holds::NoWorktree;
    use crate::worktrees::HostFailure;

    let holds = NoWorktree::default();
    let thread = ThreadId::generate();
    assert!(holds.failed(1, &thread, Some(HostFailure::Storage)).1);
    assert!(!holds.failed(2, &thread, Some(HostFailure::Storage)).1);
    holds.forget(1);
    assert!(!holds.failed(3, &thread, Some(HostFailure::Storage)).1);
    holds.forget(2);
    assert!(!holds.failed(3, &thread, Some(HostFailure::Storage)).1);
    holds.forget(3);
    assert!(holds.failed(4, &thread, Some(HostFailure::Storage)).1);
}

#[test]
fn a_failing_worktree_backs_off_up_to_its_cap_then_spends_attempts() {
    use crate::daemon::holds::{WORKTREE_HOLDS, worktree_wait};
    let (base, max) = (Duration::from_secs(30), Duration::from_mins(10));
    let waits: Vec<_> = (1..=7).map(|failed| worktree_wait(failed, base, max).unwrap().as_secs()).collect();
    assert_eq!(waits, [30, 60, 120, 240, 480, 600, 600]);
    assert_eq!(worktree_wait(WORKTREE_HOLDS, base, max), Some(max));
    assert_eq!(worktree_wait(WORKTREE_HOLDS + 1, base, max), None, "bounded: the failure spends an attempt");
}
