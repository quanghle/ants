//! What ants and humans ask the keeper in `ants signer` ([`TaskRequest`]), and what is due to a daemon's ant or held
//! by it ([`TaskDue`], in [`TASK_QUEUE_BUCKET`]).

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::milestone::removal::OutstandingDisarm;
use super::milestone::{FocusOp, MilestoneId, MilestoneOp};
use super::{
    Assignee, BlockerBatchDraft, BlockerBatchItem, BlockerLedger, BlockerReceiptKey, BoardPrefix, PendingBlockerBatch,
    Requester, TaskChange, TaskDraft, TaskId, TaskKind, TaskRefusal, WaitOutcome, WaitSpec,
};
use crate::{AdminProof, CloseDuplicate, Error, PersonAnswerEvidence, TASKADM_TTL, ThreadId, UserId, subject};
#[cfg(doc)]
use crate::{TASK_QUEUE_BUCKET, TASKADM_REPEAT, TASKS_BUCKET};

/// What a [`TaskRequest`] asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskOp {
    /// Create `draft` on board `board`, as the next child of `parent` when given, else under a base the keeper picks.
    Create {
        board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<TaskId>,
        draft: TaskDraft,
    },
    /// Make `change` of task `task`; never [`TaskChange::Created`].
    Change {
        task: TaskId,
        change: TaskChange,
    },
    /// Read the caller's ledger, scoped to boards on whose lead chain the caller currently sits.
    ReadBlockerLedger {
        boards: Vec<BoardPrefix>,
    },
    /// Freeze a new digest or replace an unread digest at the observed generation and active ID.
    PrepareBlockerBatch {
        expected_generation: u64,
        expected_active: Option<String>,
        batch: BlockerBatchDraft,
    },
    /// Record the envelope published for this batch by the sending daemon.
    MarkBatchDispatched {
        batch_id: String,
        message_id: Uuid,
    },
    /// Accept this digest on the receiving daemon's envelope ID.
    TakeBlockerBatch {
        batch_id: String,
        message_id: Uuid,
    },
    /// Record successful handling on the owning envelope.
    SettleBlockerBatch {
        batch_id: String,
        message_id: Uuid,
    },
    /// Clear a withdrawn or terminally failed delivery. An accepted batch requires its owning envelope.
    AbandonBlockerBatch {
        batch_id: String,
        message_id: Uuid,
    },
    ResolveBlockerReceipt {
        key: BlockerReceiptKey,
    },
    /// Claim one missing-review alert per episode and lead route; retries return whether it was claimed.
    ClaimReviewBlockerAlert {
        task: TaskId,
        episode: String,
        /// False checks whether the alert was already claimed; true records publication.
        claim: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        escalate_after: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<super::ReviewBlockerDigest>,
    },
    /// Act on a milestone ([`MilestoneOp`]).
    Milestone(MilestoneOp),
    /// Set a board's focus or its spillover and backlog ([`FocusOp`]).
    BoardFocus(FocusOp),
}

impl TaskOp {
    /// Whether this is a blocker digest request, independent of the task log.
    pub fn is_blocker_ledger(&self) -> bool {
        matches!(
            self,
            Self::ReadBlockerLedger { .. }
                | Self::ClaimReviewBlockerAlert { .. }
                | Self::PrepareBlockerBatch { .. }
                | Self::MarkBatchDispatched { .. }
                | Self::TakeBlockerBatch { .. }
                | Self::SettleBlockerBatch { .. }
                | Self::AbandonBlockerBatch { .. }
                | Self::ResolveBlockerReceipt { .. }
        )
    }

    /// Whether this acts on a milestone or a board's focus.
    pub fn is_milestone(&self) -> bool {
        matches!(self, Self::Milestone(_) | Self::BoardFocus(_))
    }
}

/// An ant's or a human's request to change the tasks, on [`subject::taskadm`] (an ant's, an assistant's too) or
/// [`subject::taskadm_human`]: core NATS, not stored. Only the keeper in `ants signer` answers, on
/// [`subject::taskadm_reply`], which only the requester reads, and writes [`TASKS_BUCKET`] for it once it checked the
/// change; when `last` is given, only while the task's last record is still at that stream sequence, else it answers
/// [`TaskOutcome::Changed`]. The requester repeats the request with the same id while no answer arrives
/// ([`TASKADM_REPEAT`]); the keeper answers a repeat with its first answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskRequest {
    pub id: Uuid,
    /// The ant or human asking.
    pub by: UserId,
    /// Whether `by` asks as a human, on [`subject::taskadm_human`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub human: bool,
    /// Whether `by` asks as a webhook, on [`subject::taskadm_webhook`] for the board it creates on: it only creates,
    /// and what it creates is of untrusted origin.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub webhook: bool,
    pub op: TaskOp,
    /// The attempt the change is made under, which must be the task's live one: a daemon's changes of its attempt,
    /// and the ant's own declarations on the attempt's thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
    /// The stream sequence of the task's last record as the requester read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<u64>,
    /// The thread the requester was handling when it asked, for the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    pub requested_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    /// Proof that `by`, a human, asks from a device carrying the admin role ([`AdminProof`]), signed over
    /// [`TaskRequest::admin_signed`]: on input supplied to a wait on someone else. The keeper checks it and never
    /// stores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_proof: Option<AdminProof>,
    /// An admin's answer to a person wait on someone else ([`PersonAnswerEvidence`]), as the waiting ant's daemon
    /// forwards it with the [`TaskChange::WaitFired`] naming the admin: the keeper checks the admin's signature and
    /// never stores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_evidence: Option<Box<PersonAnswerEvidence>>,
}

impl TaskRequest {
    /// A request of `by` expiring [`TASKADM_TTL`] from now.
    pub fn new(by: &Requester, op: TaskOp) -> Self {
        let requested_at = Utc::now();
        let expires_at = requested_at + chrono::TimeDelta::from_std(TASKADM_TTL).expect("a short duration");
        Self {
            id: Uuid::now_v7(),
            by: by.id().clone(),
            human: by.is_human(),
            webhook: matches!(by, Requester::Webhook(_)),
            op,
            fence: None,
            last: None,
            thread_id: None,
            requested_at,
            expires_at,
            admin_proof: None,
            answer_evidence: None,
        }
    }

    /// Supply input to `task` under the attempt and wait as read. A revision from a displayed wait, when given,
    /// prevents a later read from silently retargeting the action.
    pub fn supply_input(
        by: &Requester,
        task: &super::Task,
        revision: Option<u64>,
        input: String,
    ) -> Result<Self, TaskRefusal> {
        let (fence, revision) = task.check_input_wait(revision)?;
        let change = TaskChange::InputSupplied { revision, input };
        let mut request = Self::new(by, TaskOp::Change { task: task.id.clone(), change });
        request.fence = Some(fence);
        Ok(request)
    }

    pub fn requester(&self) -> Requester {
        match (self.human, self.webhook) {
            (true, _) => Requester::Human(self.by.clone()),
            (false, true) => Requester::Webhook(self.by.clone()),
            (false, false) => Requester::Ant(self.by.clone()),
        }
    }

    /// The board of a task creation or change.
    fn board(&self) -> Option<BoardPrefix> {
        match &self.op {
            TaskOp::Create { board, .. } => Some(board.clone()),
            TaskOp::Change { task, .. } => Some(task.board()),
            TaskOp::BoardFocus(op) => Some(op.board().clone()),
            _ => None,
        }
    }

    /// The task the request changes, if any.
    pub fn task(&self) -> Option<&TaskId> {
        match &self.op {
            TaskOp::Change { task, .. } => Some(task),
            TaskOp::ClaimReviewBlockerAlert { task, .. } => Some(task),
            _ => None,
        }
    }

    pub fn subject(&self) -> String {
        match (self.human, self.webhook) {
            (true, _) => subject::taskadm_human(&self.by),
            (false, true) => self
                .board()
                .map_or_else(|| subject::taskadm(&self.by), |board| subject::taskadm_webhook(&self.by, &board)),
            (false, false) => subject::taskadm(&self.by),
        }
    }

    pub fn reply_subject(&self) -> String {
        subject::taskadm_reply(&self.by)
    }

    /// Check that the request arrived on its own [`TaskRequest::subject`]. Credentials pin each user to its own, only a
    /// human's carry [`subject::taskadm_human`] and only a webhook's [`subject::taskadm_webhook`], for the boards it
    /// creates on, while the body is whatever the publisher wrote, so a request naming another user, a human asked for
    /// on an ant's subject, or a board other than the subject's, is forged.
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if !(self.op.is_blocker_ledger() && (self.human || self.webhook)) && subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "task request", user: self.by.clone(), at: subject.to_owned() })
    }

    pub fn is_expired(&self, now: DateTime<Utc>) -> bool {
        now >= self.expires_at
    }

    /// Why the request is malformed, if it is: a creation asked for as a change, a fence on a creation, or a change of
    /// the live attempt without its fence.
    pub fn check_op(&self) -> Result<(), TaskRefusal> {
        let invalid = |why: &str| Err(TaskRefusal::Invalid { why: why.to_owned() });
        match &self.op {
            op if op.is_blocker_ledger() && (self.webhook || self.human) => {
                invalid("a blocker ledger request requires an ant")
            }
            op if op.is_blocker_ledger() && (self.fence.is_some() || self.last.is_some()) => {
                invalid("a blocker ledger request names no attempt and no task revision")
            }
            TaskOp::Create { .. } if self.fence.is_some() || self.last.is_some() => {
                invalid("a creation names no attempt and no last record")
            }
            op if op.is_milestone() && (self.webhook || self.fence.is_some() || self.last.is_some()) => {
                invalid("a milestone or focus request is a lead's or a human's, naming no attempt and no task revision")
            }
            TaskOp::Milestone(op) => op.check().or_else(|why| invalid(&why)),
            TaskOp::BoardFocus(op) => op.check().or_else(|why| invalid(&why)),
            TaskOp::Change {
                change:
                    TaskChange::DuplicateDepReplaced { .. }
                    | TaskChange::DuplicateSettled { .. }
                    | TaskChange::Closed { duplicate: CloseDuplicate { pending: Some(_), .. }, .. },
                ..
            } => invalid("only the keeper moves a duplicate's dependents and milestone"),
            TaskOp::Change { change: TaskChange::Created { .. }, .. } => invalid("a task is created by a creation"),
            TaskOp::Change { change: TaskChange::WaitSet { wait }, .. } if wait.review_target.is_some() => {
                invalid("only the keeper names the pull request a review wait reviews")
            }
            TaskOp::Change { change, .. } if change.needs_fence() && self.fence.is_none() => {
                invalid("a change of the live attempt names its fence")
            }
            _ if self.admin_proof.is_some() && !self.human => invalid("only a human proves the admin role"),
            TaskOp::Change {
                change: TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(_), .. },
                ..
            } if self.answer_evidence.is_some() && !self.human && !self.webhook => Ok(()),
            _ if self.answer_evidence.is_some() => {
                invalid("an ant forwards an admin's answer only with the person wait it ends, naming the admin")
            }
            _ => Ok(()),
        }
    }
}

/// The answer to a [`TaskRequest`], on [`subject::taskadm_reply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskReply {
    pub request_id: Uuid,
    pub by: UserId,
    pub outcome: TaskOutcome,
}

impl TaskReply {
    pub fn subject(&self) -> String {
        subject::taskadm_reply(&self.by)
    }

    /// Check that the answer arrived on its own [`TaskReply::subject`].
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "task answer", user: self.by.clone(), at: subject.to_owned() })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TaskOutcome {
    /// The change is stored as task `task`'s record at stream sequence `last`: an attempt started has that fence.
    Applied {
        task: TaskId,
        last: u64,
    },
    /// The milestone change is stored as milestone `milestone`'s record at stream sequence `last`, with the
    /// follow-up tasks it created, those it could not create and why, and the disarms a removal left to do; a repeat
    /// of the request answers the same.
    MilestoneApplied {
        milestone: MilestoneId,
        last: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        created_tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        skipped_follow_ups: Vec<crate::SkippedFollowUp>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        outstanding_disarms: Vec<OutstandingDisarm>,
    },
    /// The focus change of board `board` is stored at stream sequence `last`.
    FocusApplied {
        board: BoardPrefix,
        last: u64,
    },
    /// The task's last record is no longer at the requester's `last`: nothing changed, and the requester reads the
    /// task again.
    Changed {
        task: TaskId,
    },
    /// Milestone `milestone` kept changing meanwhile: nothing changed, and the requester reads it again.
    MilestoneChanged {
        milestone: MilestoneId,
    },
    /// Board `board`'s focus kept changing meanwhile.
    FocusChanged {
        board: BoardPrefix,
    },
    Refused {
        refusal: TaskRefusal,
    },
    BlockerLedger {
        ledger: Box<BlockerLedger>,
    },
    BatchPrepared {
        batch: Box<PendingBlockerBatch>,
    },
    LedgerChanged,
    /// Whether this lead first claimed this missing-review episode.
    ReviewBlockerAlertClaimed {
        claimed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<super::ReviewBlockerDigest>,
    },
    BatchAccepted {
        items: Vec<BlockerBatchItem>,
        prompt_text: String,
    },
    BatchSuperseded,
    LedgerUpdated,
}

/// Why a task is under its holder in [`TASK_QUEUE_BUCKET`]: due to it ([`DueReason::is_due`]: ready, in a pool, its
/// wait fired), or held by its ant's live attempt (running, parked), which is not due.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DueReason {
    /// Assigned to the ant, or the human, and ready.
    Ready,
    /// Ready in the pool of a team, unassigned on the team's board or assigned to the team: any ant under it whose
    /// capabilities name the task's area may pull it.
    Pool,
    /// Its live attempt's wait fired: its ant takes it up again.
    WaitFired,
    /// Held by its live attempt, which waits on nothing: its ant is building it.
    Running,
    /// Held by its live attempt, which waits on [`TaskDue::wait`], not fired yet.
    Parked,
}

impl DueReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Pool => "pool",
            Self::WaitFired => "wait_fired",
            Self::Running => "running",
            Self::Parked => "parked",
        }
    }

    /// Whether the task is due to its holder, to take up: not when its ant holds it, running or parked.
    pub fn is_due(self) -> bool {
        !matches!(self, Self::Running | Self::Parked)
    }
}

/// A task due to `holder`, an ant, a team (for its pool) or a human, or held by the ant of its live attempt: the
/// entry of [`task_due_key`] in [`TASK_QUEUE_BUCKET`], which the keeper puts as a task becomes due or held and deletes
/// as it stops being either. A task has one entry at most. A daemon follows the keys of its ant and of the teams it is
/// under, so it reads what its ant holds with what is due to it; the queue comes from the task log alone, so the keeper
/// can write it again from the log.
///
/// Readers should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskDue {
    pub task: TaskId,
    pub holder: Assignee,
    pub reason: DueReason,
    /// The task's priority and creation, for the order of what is due ([`due_order`]).
    pub priority: u8,
    pub created_at: DateTime<Utc>,
    /// The task's kind: a review is worked on beside the task being built.
    #[serde(default, skip_serializing_if = "TaskKind::is_task")]
    pub kind: TaskKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    /// The task's thread for the holder, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
    /// When the task became due, or held for this reason.
    pub since: DateTime<Utc>,
    /// The fence of the live attempt that holds the task, or whose wait fired, which a change made under it names
    /// ([`TaskRequest::fence`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
    /// What the live attempt waits on, parked, or waited on, its wait fired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<WaitSpec>,
    /// Where it ranks on its board ([`crate::DispatchRank::as_u8`]): 0 for a live attempt, a fired wait, P0 work or
    /// the review of P0 work. Bugs keep their ordinary rank even when spillover or backlog is off, or a milestone is
    /// frozen. On a board with no focused milestone, any other task ranks [`crate::DispatchRank::Unfocused`] (3).
    #[serde(default, skip_serializing_if = "is_zero_rank")]
    pub dispatch_rank: u8,
    /// Its board's policy sequence when the entry was projected, which an attempt started or a stall from it names
    /// ([`TaskChange::AttemptStarted`], [`TaskChange::Stalled`]): 0 for a live attempt, and while no milestone orders
    /// dispatch.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub focus_seq: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn is_zero_rank(n: &u8) -> bool {
    *n == 0
}

impl TaskDue {
    /// Whether the task is due to its holder, not held ([`DueReason::is_due`]).
    pub fn is_due(&self) -> bool {
        self.reason.is_due()
    }

    /// Whether the task is a review ([`TaskKind::Review`]).
    pub fn is_review(&self) -> bool {
        self.kind == TaskKind::Review
    }

    pub fn key(&self) -> String {
        task_due_key(self.holder.user(), &self.task)
    }

    /// Check that the entry found under key `key` of [`TASK_QUEUE_BUCKET`] is its own.
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key == self.key() {
            return Ok(());
        }
        Err(Error::ForeignTask { kind: "task due", key: self.key(), at: key.to_owned() })
    }
}

/// The key in [`TASK_QUEUE_BUCKET`] of task `task` due to `holder`: `<holder>.<task key>` ([`TaskId::key`]), so
/// what is due to an ant, a team or a human is `<holder>.>`.
pub fn task_due_key(holder: &UserId, task: &TaskId) -> String {
    format!("{holder}.{}", task.key())
}

/// The order a daemon takes up what is due: fired waits first, then the board's rank ([`TaskDue::dispatch_rank`]),
/// then priority, then age, then id; what is held, not due, after all of it, in the same order. On a board with no
/// focused milestone, a live attempt, priority-0 work and the review of priority-0 work rank 0 and the others 3
/// ([`crate::DispatchRank::Unfocused`]). Ready tasks other than reviews then order by priority, age and id, as the
/// rank only splits priority 0 from the rest; a review of priority-0 work of priority above 0 sorts ahead of
/// priority 1 to 4 tasks ranked 3. A live attempt's rank 0 changes nothing: its entry is held, after every due
/// one, or its wait fired, before them.
pub fn due_order(a: &TaskDue, b: &TaskDue) -> Ordering {
    fn rank(d: &TaskDue) -> (bool, bool, u8, u8, DateTime<Utc>, &TaskId) {
        (!d.is_due(), d.reason != DueReason::WaitFired, d.dispatch_rank, d.priority, d.created_at, &d.task)
    }
    rank(a).cmp(&rank(b))
}
