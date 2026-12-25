//! A review round that fires during an older turn survives its final reply and daemon restart, while a turn begun
//! after the review's wake was sent, whatever message it reports, is held to the turn-end rule, and a wake never sent
//! holds no turn's end back past the grace.

use ants_proto::{Assignee, Resolution, ReviewRule, ReviewVerdict};

use super::*;
use crate::tasks::dispatch;
use crate::tasks::waits::{self, checker::Checker};

#[tokio::test]
async fn review_completion_outruns_the_old_turn_end_and_wakes_the_live_fence_once() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Review the slider", "m1").await;
    let mut board = fx.stores.board(&task.board()).await.unwrap().unwrap();
    board.reviews = vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    fx.stores.boards.put(task.board().as_str(), serde_json::to_vec(&board).unwrap()).await.unwrap();

    let attempts = fx.attempts();
    let running = attempts.held_on(&thread).await.unwrap();
    attempts.remind(&running).await;
    let park = |head: &str| TaskChange::WaitSet {
        wait: WaitSpec {
            review_target: None,
            kind: WaitKind::Review,
            on: Some(head.to_owned()),
            deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
        },
    };
    let close_review = |review: TaskId, verdict, reason: &str| {
        TaskRequest::new(
            &human(),
            TaskOp::Change { task: review, change: TaskChange::closed(Resolution::Done, reason, Some(verdict)) },
        )
    };
    applied(fx.ask(&task, fence, park("aaa1111")).await);
    let old_wait = fx.task(&task).await.task.wait.unwrap();
    let review = fx.stores.descendants(&task).await.unwrap().pop().unwrap().id;
    let approve = close_review(review.clone(), ReviewVerdict::Approve, "Looks good on the previous head");
    applied(fx.lead.ask(&approve).await.unwrap());
    let old_reviews = fx.stores.descendants(&task).await.unwrap();

    applied(fx.ask(&task, fence, park("bbb2222")).await);
    let armed = attempts.held_on(&thread).await.unwrap();
    let wait = armed.task().wait.as_ref().unwrap();
    // The declaration is older than the turn, even at the request UUID's millisecond resolution.
    let started = SystemTime::from(wait.set_at) + Duration::from_millis(1);
    assert!(crate::tasks::reviews::verdict(&task, &old_reviews, wait.set_at, &board.reviews).is_none());
    let changes = close_review(review, ReviewVerdict::Changes, "Keep the keyboard focus");
    applied(fx.lead.ask(&changes).await.unwrap());

    let fired = fire_review(&fx, &attempts, &task).await;
    let fired_wait = fired.task.wait.as_ref().unwrap();
    let output = fired_wait.fired.as_ref().unwrap().output.as_deref().unwrap();
    assert!(output.contains("Keep the keyboard focus"), "{output}");
    assert!(!output.contains("previous head"), "{output}");

    // A stall decided from before the fire cannot write over the changed wait. The old turn's final reply is
    // then handled with the fired wait visible but its wake still unsent.
    assert!(
        attempts.ask_of_wait(&armed, TaskChange::Stalled { reason: STALLED.into(), focus_seq: None }).await.is_none()
    );
    attempts.turn_ended(&thread, started, None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.sent().len(), 1, "only the earlier reminder was sent");

    let restarted = fx.attempts();
    restarted.settle_held().await;
    let held = restarted.held_on(&thread).await.unwrap();
    let id = waits::wake_id(&task, fence, fired_wait);
    let text = dispatch::wake_text(&held.due, held.task(), held.task().live_attempt().unwrap().trails);
    fx.wakes.wake(&id, thread.clone(), &text).await.unwrap();
    let sent = fx.sent();
    let wake = &sent[1];
    assert_eq!(wake.thread_id, thread);
    assert_eq!(wake.wake_id(), Some(id.as_str()));
    assert!(wake.text.contains("Keep the keyboard focus"), "{}", wake.text);
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    let (_, _, old) = dispatch::wake_attempt(&waits::wake_id(&task, fence, &old_wait)).unwrap();
    let (_, _, current) = dispatch::wake_attempt(&id).unwrap();
    assert!(!dispatch::wake_is_current(&history, fence, old));
    assert!(!dispatch::wake_is_current(&history, fence + 1, current));
    assert!(dispatch::wake_is_current(&history, fence, current));

    // Replaying the same wake uses the durable send record. The old turn end still cannot consume it.
    let marks = bus::ensure_attempts(&fx.js, None, dev_b()).await.unwrap();
    let replay = OwnWakes::of(dev_b(), &fx.js, fx.sent.outbox(), SessionStore::memory(), marks);
    replay.wake(&id, thread.clone(), &wake.text).await.unwrap();
    restarted.turn_ended(&thread, started, None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.task(&task).await.task.state, TaskState::Active);
    assert_eq!(fx.sent().len(), 2, "one reminder and one review wake");

    // The review wake's own turn still has to declare.
    let sent_at = fx.wakes.sent_at(&id).await.unwrap().expect("the wake is sent");
    assert!(sent_at > started, "sent after the old turn began");
    restarted.turn_ended(&thread, SystemTime::now(), Some(&id), TurnEnd::Ended, &[], 0).await;
    let stalled = fx.task(&task).await;
    assert_eq!(stalled.task.state, TaskState::Stalled);
    assert_eq!(stalled.task.reason.as_deref(), Some(STALLED));
    assert!(!dispatch::wake_is_current(&stalled, fence, current));
}

/// Runs the wait checker until the task's review wait fired and its queue entry tells so.
async fn fire_review(fx: &Fixture, attempts: &Attempts<'_>, task: &TaskId) -> TaskHistory {
    let (_feed, entries) = watch::channel(fx.stores.due(dev_b()).await.unwrap());
    let checker = Checker {
        attempts,
        js: &fx.js,
        entries,
        workdir: std::path::Path::new("."),
        env: &Default::default(),
        remote: Default::default(),
    };
    tokio::select! {
        () = Box::pin(checker.run()) => unreachable!("the checker runs until dropped"),
        history = fx.until_within(BOUND, async || {
            if !fx.stores.due(dev_b()).await.unwrap().iter().any(|due| {
                due.task == *task && due.reason == ants_proto::DueReason::WaitFired
            }) {
                return None;
            }
            let history = fx.task(task).await;
            history.task.wait.as_ref()?.fired.as_ref()?;
            Some(history)
        }) => history.expect("the review fired"),
    }
}

/// A turn that began after the review's wake was sent is held to the turn-end rule even when its end names no
/// wake, as when a message joined the wake's turn and took the answer: once more for a declaration, then stalled.
#[tokio::test]
async fn a_turn_begun_after_the_review_wake_was_sent_is_reminded_then_stalled() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Review the slider", "m1").await;
    let mut board = fx.stores.board(&task.board()).await.unwrap().unwrap();
    board.reviews = vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    fx.stores.boards.put(task.board().as_str(), serde_json::to_vec(&board).unwrap()).await.unwrap();
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Review,
        on: Some("aaa1111".to_owned()),
        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
    };
    applied(fx.ask(&task, fence, TaskChange::WaitSet { wait }).await);
    let review = fx.stores.descendants(&task).await.unwrap().pop().unwrap().id;
    let close = TaskChange::closed(Resolution::Done, "Keep the keyboard focus", Some(ReviewVerdict::Changes));
    applied(fx.lead.ask(&TaskRequest::new(&human(), TaskOp::Change { task: review, change: close })).await.unwrap());
    let attempts = fx.attempts();
    let fired = fire_review(&fx, &attempts, &task).await;

    let id = waits::wake_id(&task, fence, fired.task.wait.as_ref().unwrap());
    fx.wakes.wake(&id, thread.clone(), "the review fired").await.unwrap();
    attempts.turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.task(&task).await.task.state, TaskState::Active);
    assert_eq!(fx.sent().len(), 2, "the review wake, then one more prompt for a declaration");
    attempts.turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.task(&task).await.task.state, TaskState::Stalled);
}

/// A wake whose publish failed leaves its record unsent, which is not taken as sent.
#[tokio::test]
async fn a_wake_whose_publish_failed_is_not_taken_as_sent() {
    let Some(fx) = Fixture::start().await else { return };
    let (_, _, thread) = fx.started("Review the slider", "m1").await;
    let marks = bus::ensure_attempts(&fx.js, None, dev_b()).await.unwrap();
    let failing: crate::mcp::Outbox = Arc::new(|_| Box::pin(async { Err(anyhow::anyhow!("the hub is out of reach")) }));
    let wakes = OwnWakes::of(dev_b(), &fx.js, failing, SessionStore::memory(), marks);
    assert!(wakes.wake("never-sent", thread, "the review fired").await.is_err());
    assert_eq!(wakes.sent_at("never-sent").await.unwrap(), None);
}

#[test]
fn a_wake_is_ahead_of_a_turn_only_within_the_grace_and_unless_sent_before_it_began() {
    use crate::tasks::attempts::{REVIEW_WAKE_GRACE, wake_ahead};
    let now = SystemTime::now();
    let (before, after) = (now - Duration::from_secs(60), now - Duration::from_secs(30));
    assert!(wake_ahead(Some(after), before, Some(before), now), "sent after the turn began");
    assert!(!wake_ahead(Some(before), after, Some(before), now), "sent before the turn began");
    assert!(wake_ahead(None, before, Some(after), now), "not sent yet, fired just now");
    let long_ago = now - REVIEW_WAKE_GRACE - Duration::from_secs(1);
    assert!(!wake_ahead(None, before, Some(long_ago), now), "never sent, past the grace: the turn end reminds");
    assert!(!wake_ahead(Some(now), before, Some(long_ago), now), "a repeat moved the record later, past the grace");
    assert!(!wake_ahead(None, before, None, now), "never fired");
}
