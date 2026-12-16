//! Watching a running prompt for progress: how long it has shown none, not counting the time the daemon itself holds
//! it ([`crate::limits::held`]), and when that passes the limits that report it and cancel it.

use std::time::Duration;

use ants_proto::StatusUpdate;
use tokio::time::Instant;

use crate::harness::PromptLimits;

/// A limit on the silence of a prompt that passed, with the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stalled {
    /// The ant's escalation chain is to be told; the prompt goes on.
    Report(Duration, u64),
    /// The prompt is to be cancelled.
    Cancel(Duration),
}

/// Whether `update` shows the harness at work: a tool call starting or changing, text, a thought or a plan. State
/// changes, queue positions, approvals and escalations are the daemon's own doing, not the harness's.
fn shows_progress(update: &StatusUpdate) -> bool {
    matches!(
        update,
        StatusUpdate::Tool { .. }
            | StatusUpdate::Message { .. }
            | StatusUpdate::Thought { .. }
            | StatusUpdate::Plan { .. }
    )
}

/// The silence of a prompt since its last progress: a tool call starting or changing status, text, a thought or a plan.
pub(super) struct Stall {
    report: Option<Duration>,
    cancel: Option<Duration>,
    last: Instant,
    held_since: Option<Instant>,
    admitted: bool,
    reports: u64,
    reported: bool,
    cancelled: bool,
}

impl Stall {
    /// Watch a prompt under the stall limits of `limits` once it is admitted to the pool.
    pub(super) fn new(limits: PromptLimits) -> Self {
        let PromptLimits { stall_report: report, stall_cancel: cancel, .. } = limits;
        Self {
            report,
            cancel,
            last: Instant::now(),
            held_since: None,
            admitted: false,
            reports: 0,
            reported: false,
            cancelled: false,
        }
    }

    /// Start the clock at admission, preserving progress already observed since then.
    pub(super) fn admit(&mut self, at: Instant) {
        self.admitted = true;
        self.last = self.last.max(at);
    }

    /// Note that the prompt made progress just now. Returns whether it was reported and not yet cancelled: it
    /// recovered, and a later silence is reported again.
    pub(super) fn progressed(&mut self) -> bool {
        self.last = Instant::now();
        std::mem::take(&mut self.reported) && !self.cancelled
    }

    /// Note `update` of the harness, which counts as progress if it [shows](shows_progress) the harness at work.
    /// Returns what [`Self::progressed`] does, and false for any other.
    pub(super) fn saw(&mut self, update: &StatusUpdate) -> bool {
        shows_progress(update) && self.progressed()
    }

    /// Whether the prompt was cancelled for its silence.
    pub(super) fn cancelled(&self) -> bool {
        self.cancelled
    }

    /// Exclude only the held interval since the last progress, even across overlapping holds.
    pub(super) fn hold(&mut self, held: bool) {
        if held {
            self.held_since.get_or_insert_with(Instant::now);
        } else if let Some(start) = self.held_since.take() {
            self.last += Instant::now() - start.max(self.last);
        }
    }

    /// Wait until the prompt has shown no progress for the next limit it has not passed: a report once, then the
    /// cancel once. Never ends before admission, while held, when no limits are set or once both are spent.
    pub(super) async fn next(&mut self) -> Stalled {
        if !self.admitted || self.held_since.is_some() {
            return std::future::pending().await;
        }
        let report = self
            .report
            .filter(|_| !self.reported && !self.cancelled)
            .map(|after| Stalled::Report(after, self.reports + 1));
        let cancel = self.cancel.filter(|_| !self.cancelled).map(Stalled::Cancel);
        let due = |stalled: Stalled| match stalled {
            Stalled::Report(after, _) | Stalled::Cancel(after) => (self.last + after, stalled),
        };
        let Some((at, stalled)) = report.into_iter().chain(cancel).map(due).min_by_key(|(at, _)| *at) else {
            return std::future::pending().await;
        };
        tokio::time::sleep_until(at).await;
        match stalled {
            Stalled::Report(_, n) => {
                self.reports = n;
                self.reported = true;
            }
            Stalled::Cancel(_) => self.cancelled = true,
        }
        stalled
    }
}

#[cfg(test)]
mod tests {
    //! The stall clock excludes daemon holds and restarts on harness progress.

    use super::*;

    fn stall(report: u64, cancel: u64) -> Stall {
        let secs = |s: u64| Some(Duration::from_secs(s)).filter(|d| !d.is_zero());
        let mut stall = Stall::new(PromptLimits {
            stall_report: secs(report),
            stall_cancel: secs(cancel),
            ..PromptLimits::default()
        });
        stall.admit(Instant::now());
        stall
    }

    #[tokio::test(start_paused = true)]
    async fn a_prompt_with_no_progress_is_reported_then_cancelled() {
        let mut stall = stall(10, 30);
        let began = Instant::now();
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert_eq!(began.elapsed(), Duration::from_secs(10));
        assert_eq!(stall.next().await, Stalled::Cancel(Duration::from_secs(30)));
        assert_eq!(began.elapsed(), Duration::from_secs(30));
        let spent = tokio::time::timeout(Duration::from_secs(3600), stall.next()).await;
        assert!(spent.is_err(), "nothing more to wait for");
    }

    #[test]
    fn only_the_harness_at_work_is_progress() {
        let text = || "x".to_owned();
        let tool = StatusUpdate::Tool { id: text(), title: None, tool_kind: None, status: None, paths: None };
        assert!(shows_progress(&tool));
        assert!(shows_progress(&StatusUpdate::Message { text: text() }));
        assert!(shows_progress(&StatusUpdate::Thought { text: text() }));
        assert!(shows_progress(&StatusUpdate::Plan { steps: Vec::new() }));
        assert!(!shows_progress(&StatusUpdate::Queued { message: uuid::Uuid::nil(), ahead: 1 }));
        assert!(!shows_progress(&StatusUpdate::Approval { request_id: uuid::Uuid::nil() }));
        assert!(!shows_progress(&StatusUpdate::State { state: ants_proto::State::WaitingApproval }));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_starts_the_silence_over() {
        let mut stall = stall(10, 30);
        let began = Instant::now();
        tokio::time::sleep(Duration::from_secs(8)).await;
        stall.progressed();
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert_eq!(began.elapsed(), Duration::from_secs(18));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(stall.progressed());
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 2), "reported again");
        assert_eq!(began.elapsed(), Duration::from_secs(33));
        assert_eq!(stall.next().await, Stalled::Cancel(Duration::from_secs(30)));
        assert_eq!(began.elapsed(), Duration::from_secs(53));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_after_a_report_recovers_and_a_later_silence_is_reported_again() {
        let mut stall = stall(10, 30);
        assert!(!stall.progressed(), "nothing was reported");
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert!(stall.progressed());
        assert!(!stall.progressed(), "recovered once");
        let again = Instant::now();
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 2));
        assert_eq!(again.elapsed(), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_after_the_cancel_recovers_nothing() {
        let mut stall = stall(10, 30);
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert_eq!(stall.next().await, Stalled::Cancel(Duration::from_secs(30)));
        assert!(stall.cancelled());
        assert!(!stall.progressed());
    }

    #[tokio::test(start_paused = true)]
    async fn time_held_is_not_silence() {
        let mut stall = stall(10, 30);
        let began = Instant::now();
        tokio::time::sleep(Duration::from_secs(6)).await;
        stall.hold(true);
        assert!(tokio::time::timeout(Duration::from_secs(3600), stall.next()).await.is_err(), "held, nothing is due");
        stall.hold(false);
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert_eq!(began.elapsed(), Duration::from_secs(3600 + 10));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_during_overlapping_holds_restarts_the_count_at_release() {
        let mut stall = stall(10, 30);
        stall.hold(true);
        tokio::time::sleep(Duration::from_secs(5)).await;
        stall.progressed();
        tokio::time::sleep(Duration::from_secs(4)).await;
        stall.hold(true);
        stall.hold(false);
        let released = Instant::now();
        assert_eq!(stall.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert_eq!(released.elapsed(), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn a_limit_of_zero_never_comes() {
        let mut only_cancel = stall(0, 30);
        assert_eq!(only_cancel.next().await, Stalled::Cancel(Duration::from_secs(30)));
        let mut only_report = stall(10, 0);
        assert_eq!(only_report.next().await, Stalled::Report(Duration::from_secs(10), 1));
        assert!(tokio::time::timeout(Duration::from_secs(3600), only_report.next()).await.is_err());
        assert!(tokio::time::timeout(Duration::from_secs(3600), stall(0, 0).next()).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_report_due_after_the_cancel_is_dropped() {
        let mut stall = stall(30, 10);
        assert_eq!(stall.next().await, Stalled::Cancel(Duration::from_secs(10)));
        assert!(tokio::time::timeout(Duration::from_secs(3600), stall.next()).await.is_err());
    }
}
