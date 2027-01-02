//! The task log: each change of a task a [`TaskEvent`], stored as a [`TaskRecord`] with the task as the event left it,
//! and the fold that makes a task's state of its events ([`Task::apply`], [`Task::fold`]).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::milestone::removal::{CandidateDecision, RemovalAction, ScopeApproval};
use super::{
    Acceptance, Assignee, Attempt, AttemptEnd, AttemptTrails, Branch, DepKind, Dependency, Ending, Link, MAX_MISSES,
    MAX_TASK_ACCEPTANCE, MAX_TASK_BODY, MAX_TASK_REASON, MAX_TASK_THREADS, MAX_TRAIL_RUNS, NoTrail, ReviewOf,
    ReviewVerdict, Task, TaskId, TaskKind, TaskRefusal, TaskState, TaskThread, Wait, WaitFiring, WaitKind, WaitOutcome,
    WaitSpec, check_area, check_field, check_no_trail, check_priority, check_reason, check_reference_url, check_text,
    check_title,
};
#[cfg(doc)]
use crate::TASKS_BUCKET;
use crate::{ChannelId, Machine, RunId, ThreadId, UserId};

/// How a task is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    Done,
    Failed,
}

impl Resolution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    fn state(self) -> TaskState {
        match self {
            Self::Done => TaskState::Done,
            Self::Failed => TaskState::Failed,
        }
    }

    fn end(self) -> AttemptEnd {
        match self {
            Self::Done => AttemptEnd::Done,
            Self::Failed => AttemptEnd::Failed,
        }
    }
}

/// What a creation of untrusted origin may not name: whatever would let text from outside trust change what trusted
/// work does, or whose queue gets work, before a human or the board's lead accepts it.
pub const UNTRUSTED_CREATE: &str = "a task of untrusted origin names no assignee, no parent and no parent-child \
                                    dependency: it waits in the board lead's triage, which assigns it";

/// A new task as its creator writes it; the keeper picks its id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskDraft {
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub body: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub acceptance: String,
    pub kind: TaskKind,
    pub priority: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<Assignee>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deps: Vec<Dependency>,
    /// Created deferred until then, when later than its creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<Link>,
    /// The thread its creator was on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<ThreadId>,
    /// Whether it comes from outside trust: asked for on an untrusted thread, or by a webhook (which the keeper
    /// marks so whatever the draft says). It goes to triage ([`Task::in_triage`]) and may name neither an assignee,
    /// nor a parent, nor a parent-child dependency ([`UNTRUSTED_CREATE`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untrusted: bool,
    /// Of a review task the keeper creates from its board's review policy: what it reviews. No requester names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<Box<ReviewOf>>,
    /// Whether its attempts are exempt from using a trail ([`Task::no_trail`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_trail: bool,
    /// Whether its assignment to an ant is recoverable ([`Task::recoverable`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recoverable: bool,
}

impl TaskDraft {
    /// A task of `title` at priority `priority`, and nothing else.
    pub fn new(title: impl Into<String>, priority: u8) -> Self {
        Self {
            title: title.into(),
            body: String::new(),
            acceptance: String::new(),
            kind: TaskKind::Task,
            priority,
            area: None,
            assignee: None,
            deps: Vec::new(),
            defer_until: None,
            links: Vec::new(),
            origin: None,
            untrusted: false,
            review: None,
            no_trail: false,
            recoverable: false,
        }
    }

    /// Refuse, of an untrusted draft for task `id` asked by `by`, what would reach trusted work: an assignee, a
    /// parent (a dotted id, or a parent-child dependency), each of which a parent waits for. A blocker of its own,
    /// a link or a related task changes no other task, and stays.
    fn check_untrusted(&self, id: &TaskId, by: &UserId) -> Result<(), TaskRefusal> {
        let named = if self.assignee.is_some() {
            "an assignee"
        } else if id.parent().is_some() {
            "a parent"
        } else if self.deps.iter().any(|d| d.kind == super::DepKind::ParentChild) {
            "a parent-child dependency"
        } else {
            return Ok(());
        };
        let what = format!("create a task of untrusted origin naming {named}: {UNTRUSTED_CREATE}");
        Err(TaskRefusal::NotAllowed { by: by.clone(), what })
    }

    /// The task `id` it makes, created by `by` at `at`, checked ([`Task::check`]).
    pub fn task(&self, id: TaskId, by: &UserId, at: DateTime<Utc>) -> Result<Task, TaskRefusal> {
        if self.untrusted {
            self.check_untrusted(&id, by)?;
        }
        let deferred = self.defer_until.filter(|until| *until > at);
        let task = Task {
            id,
            title: self.title.clone(),
            body: self.body.clone(),
            acceptance: self.acceptance.clone(),
            kind: self.kind,
            priority: self.priority,
            area: self.area.clone(),
            assignee: self.assignee.clone(),
            deps: self.deps.clone(),
            state: if deferred.is_some() { TaskState::Deferred } else { TaskState::Open },
            defer_until: deferred,
            reason: None,
            threads: Vec::new(),
            links: self.links.clone(),
            attempt: None,
            attempts: 0,
            misses: 0,
            wait: None,
            origin: self.origin.clone(),
            untrusted: self.untrusted,
            accepted: None,
            review: self.review.as_deref().cloned(),
            no_trail: self.no_trail,
            recoverable: self.recoverable,
            verdict: None,
            duplicate_of: None,
            created_by: by.clone(),
            created_at: at,
            updated_at: at,
            graph_seq: 0,
            priority_seq: 0,
            pending_removal_watches: Vec::new(),
            pending_duplicate: None,
            result_responsibility: None,
            result_responsibilities: Vec::new(),
        };
        task.check()?;
        Ok(task)
    }
}

/// An explicit change of responsibility for a result pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResultAction {
    Handoff { task: TaskId },
    Hold { reason: String, until: DateTime<Utc> },
    Resume,
    Abandon { reason: String },
}

/// A deliberate hold retains the current owner and a condition for resumption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResultHold {
    pub reason: String,
    pub until: DateTime<Utc>,
}

/// The explicit responsibility of a linked result: it remains on a closed task for audit and stack traversal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResultResponsibility {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<ResultHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abandoned: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resumed: bool,
}

impl std::fmt::Display for ResultAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Handoff { task } => write!(f, "handoff to {task}"),
            Self::Hold { reason, until } => write!(f, "hold: {reason} until {}", until.to_rfc3339()),
            Self::Resume => f.write_str("resumed"),
            Self::Abandon { reason } => write!(f, "abandoned: {reason}"),
        }
    }
}

impl std::fmt::Display for ResultResponsibility {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.url)?;
        if let Some(task) = &self.handoff {
            write!(f, "; handoff to {task}")?;
        }
        if let Some(hold) = &self.hold {
            write!(f, "; hold: {} until {}", hold.reason, hold.until.to_rfc3339())?;
        }
        if let Some(reason) = &self.abandoned {
            write!(f, "; abandoned: {reason}")?;
        }
        if self.resumed {
            write!(f, "; resumed")?;
        }
        Ok(())
    }
}

/// One change of a task, as a [`TaskEvent`] carries it and a [`crate::TaskRequest`] asks for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TaskChange {
    /// The task is created as `draft` says, under the id the event names.
    Created {
        draft: TaskDraft,
    },
    /// The fields given change; at least one is. `no_trail` sets or clears the task's exemption from trails, for the
    /// attempts started after.
    Edited {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acceptance: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<TaskKind>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        no_trail: Option<bool>,
    },
    Prioritized {
        priority: u8,
    },
    /// The area set, or cleared with none.
    AreaSet {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        area: Option<String>,
    },
    /// Assigned to `to`, or to none, back to the board's pool. Refused while an attempt of another ant is live. Of a
    /// task in triage it accepts it too; of a stalled task, it opens it again with its misses starting over.
    /// `recoverable` marks an assignment to an ant recoverable ([`Task::recoverable`]); an assignment without it is
    /// pinned, clearing any mark.
    Assigned {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<Assignee>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        recoverable: bool,
    },
    /// A recoverable task assigned to an ant, ready and unstarted past its assigned clock while its ant is held, goes
    /// back to its board's pool once, its mark cleared, for the reason given. Refused under a live attempt. Only the
    /// leads' daemons make it, as a lead of the board, naming the task's last record.
    Recovered {
        reason: String,
    },
    DependencyAdded {
        dep: Dependency,
    },
    DependencyRemoved {
        dep: Dependency,
    },
    /// Left until `until`, of an open or stalled task.
    Deferred {
        until: DateTime<Utc>,
    },
    Undeferred,
    /// The daemon serving `ant` started an attempt on `thread`: the task is active, assigned to the ant when it was
    /// in a pool, and `thread` is its thread for the ant. The attempt's fence is the stream sequence of this event's
    /// record ([`TaskRecord::settle`]). `trails` is whether the attempt uses a trail, as the daemon decided from the
    /// task and its switches. `channel` is the channel a new thread starts in, the board's ([`TaskThread::channel`]),
    /// the keeper refusing any other; a thread the task had already keeps its own.
    AttemptStarted {
        ant: UserId,
        thread: ThreadId,
        machine: Machine,
        trails: AttemptTrails,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel: Option<ChannelId>,
        /// The board's policy sequence the daemon read the task due at ([`crate::TaskDue::focus_seq`]), which the
        /// keeper checks against its own once milestones order dispatch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus_seq: Option<u64>,
    },
    /// The live attempt's daemon or session went: the attempt ends lost, the task is open again with its assignee
    /// kept, and counts a miss.
    AttemptLost,
    /// The live attempt's daemon stopped in order (a restart, an upgrade, a stop, a config reload's drain) while it
    /// ran: the attempt ends interrupted, the task is open again with its assignee kept, and no miss is counted.
    AttemptInterrupted,
    /// The live attempt's branch, and whether it holds commits its remote lacks.
    AttemptBranch {
        branch: Branch,
    },
    /// A trail run started with `run_trail` from the live attempt's thread is linked to the attempt, which keeps the
    /// first [`MAX_TRAIL_RUNS`].
    AttemptTrailRun {
        run: RunId,
    },
    /// The live attempt gives a reason to do its work without a trail, before development starts.
    AttemptNoTrail {
        reason: String,
    },
    /// The live attempt parks on a wait: the task is waiting, the attempt staying live. A wait still armed is replaced,
    /// firing no more.
    WaitSet {
        wait: WaitSpec,
    },
    /// The wait fired: the task is active again under the same attempt. `output` is what the check that fired it
    /// saw, for the ant ([`WaitFiring::output`]). `answered_by` is who answered a person wait for the person it names,
    /// the board's owner ([`super::Rights::answers_for_anyone`]), as the ant's daemon saw the message's sender, or an
    /// admin, whose proof the daemon forwards to the keeper ([`crate::TaskRequest::answer_evidence`]).
    WaitFired {
        outcome: WaitOutcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        answered_by: Option<UserId>,
    },
    /// The checker marks what the ant was told to clear on its armed pull request wait; empty clears the mark.
    WaitMarked {
        blockers: Vec<String>,
    },
    /// The named person, a lead or the board's owner supplied the input requested by the armed wait of this revision.
    InputSupplied {
        revision: u64,
        input: String,
    },
    /// The task is released to `to`, or to none, with a reason: any live attempt ends released and the task is open.
    Released {
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<Assignee>,
    },
    /// Nothing moves the task: any live attempt ends stalled, counting a miss.
    Stalled {
        reason: String,
        /// Of a ready or pool task stalled with no live attempt: the board's policy sequence the lead read it due at
        /// ([`crate::TaskDue::focus_seq`]); none for a parked wait's deadline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus_seq: Option<u64>,
    },
    /// The task is closed as done or failed, with a reason; any live attempt ends so. A review closed as done carries
    /// its verdict, the reason saying what to change for [`ReviewVerdict::Changes`]; one closed as failed was not made,
    /// and carries none. No other kind carries a verdict.
    ///
    /// A close as done under a live attempt must have met its trail rule ([`Attempt::lacks_trail`]).
    Closed {
        resolution: Resolution,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verdict: Option<ReviewVerdict>,
        /// Of a close as a duplicate: the original, and what leaving its milestone takes.
        #[serde(flatten)]
        duplicate: CloseDuplicate,
    },
    /// The keeper moved a dependent's `Blocks(from)` onto `to`, as `from` closed as a duplicate of `to`: it never
    /// comes from a request.
    DuplicateDepReplaced {
        from: TaskId,
        to: TaskId,
    },
    /// The keeper made what the task's close as a duplicate left pending ([`Task::pending_duplicate`]), but for the
    /// changes the log refused, `skipped`: it never comes from a request.
    DuplicateSettled {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        skipped: Vec<super::SkippedMove>,
    },
    /// A closed or stalled task is open again; its misses start over.
    Reopened {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Linked {
        link: Link,
    },
    Unlinked {
        link: Link,
    },
    /// The pull request link `from` is replaced by `to` where it stands, in one change, keeping the order of the
    /// links, whose last pull request is the task's result: a page of the colony's forge linked before the forge
    /// announced itself, stored again in the form the forge names it by, with its merge. Both name a pull request of
    /// the same number; no other link holds `to` already. Only the keeper makes it, from the forge's state.
    LinkReplaced {
        from: Link,
        to: Link,
    },
    /// Remove the named reference by exact URL, without removing any other kind of link; with no reference of that URL,
    /// the pull request link of that URL instead, unless it records a merge (a link made by mistake).
    ReferenceRemoved {
        url: String,
    },
    /// A note on the task, kept in its log only.
    Noted {
        note: String,
    },
    /// Set or clear the responsibility for a linked result pull request.
    ResultResponsibility {
        url: String,
        action: ResultAction,
    },
    /// A task in triage, of untrusted origin, is accepted as it stands, by a human or its board's lead: it can be ready
    /// from now on.
    Accepted,
    /// A review task is asked again, for the parent's wait on review set at `round`, of the head `head` in the pull
    /// request `pull_request`: closed, it opens again with its misses starting over unless it reviewed that same head,
    /// named, whose verdict stands. Asked in its own round, an open review learns the pull request the parent linked
    /// since. Only the keeper makes it, from the board's review policy.
    ReviewAsked {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pull_request: Option<String>,
        /// The reviewer selected for the round, when it changes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reviewer: Option<Assignee>,
        round: DateTime<Utc>,
    },
}

impl TaskChange {
    /// A close as `resolution` for `reason`, with a review's verdict, as no duplicate.
    pub fn closed(resolution: Resolution, reason: impl Into<String>, verdict: Option<ReviewVerdict>) -> Self {
        Self::Closed { resolution, reason: reason.into(), verdict, duplicate: CloseDuplicate::default() }
    }

    /// Whether the change moves the task in the dependency graph, settling [`Task::graph_seq`]: its creation, close
    /// or reopening, a dependency added, removed or moved, or a change of its kind.
    pub fn moves_graph(&self) -> bool {
        matches!(
            self,
            Self::Created { .. }
                | Self::Closed { .. }
                | Self::Reopened { .. }
                | Self::DependencyAdded { .. }
                | Self::DependencyRemoved { .. }
                | Self::DuplicateDepReplaced { .. }
                | Self::Edited { kind: Some(_), .. }
        )
    }

    /// Whether the change ends the live attempt as cut from under its ant: lost, or interrupted by its daemon's stop.
    pub fn cuts_attempt(&self) -> bool {
        matches!(self, Self::AttemptLost | Self::AttemptInterrupted)
    }

    /// Whether the change is made only under the live attempt and so names its fence.
    pub fn needs_fence(&self) -> bool {
        matches!(
            self,
            Self::AttemptLost
                | Self::AttemptInterrupted
                | Self::AttemptBranch { .. }
                | Self::AttemptTrailRun { .. }
                | Self::AttemptNoTrail { .. }
                | Self::WaitSet { .. }
                | Self::WaitFired { .. }
                | Self::WaitMarked { .. }
                | Self::InputSupplied { .. }
        )
    }

    /// The change's name on the wire.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Created { .. } => "created",
            Self::Edited { .. } => "edited",
            Self::Prioritized { .. } => "prioritized",
            Self::AreaSet { .. } => "area_set",
            Self::Assigned { .. } => "assigned",
            Self::Recovered { .. } => "recovered",
            Self::DependencyAdded { .. } => "dependency_added",
            Self::DependencyRemoved { .. } => "dependency_removed",
            Self::Deferred { .. } => "deferred",
            Self::Undeferred => "undeferred",
            Self::AttemptStarted { .. } => "attempt_started",
            Self::AttemptLost => "attempt_lost",
            Self::AttemptInterrupted => "attempt_interrupted",
            Self::AttemptBranch { .. } => "attempt_branch",
            Self::AttemptTrailRun { .. } => "attempt_trail_run",
            Self::AttemptNoTrail { .. } => "attempt_no_trail",
            Self::WaitSet { .. } => "wait_set",
            Self::WaitFired { .. } => "wait_fired",
            Self::WaitMarked { .. } => "wait_marked",
            Self::InputSupplied { .. } => "input_supplied",
            Self::Released { .. } => "released",
            Self::Stalled { .. } => "stalled",
            Self::Closed { .. } => "closed",
            Self::DuplicateDepReplaced { .. } => "duplicate_dep_replaced",
            Self::DuplicateSettled { .. } => "duplicate_settled",
            Self::Reopened { .. } => "reopened",
            Self::Linked { .. } => "linked",
            Self::Unlinked { .. } => "unlinked",
            Self::LinkReplaced { .. } => "link_replaced",
            Self::ReferenceRemoved { .. } => "reference_removed",
            Self::Noted { .. } => "noted",
            Self::ResultResponsibility { .. } => "result_responsibility",
            Self::Accepted => "accepted",
            Self::ReviewAsked { .. } => "review_asked",
        }
    }
}

/// What a close as a duplicate carries ([`TaskChange::Closed`]): the original, and, when the duplicate leaves a
/// milestone the original is not in, the removal's preview, approval and candidate decision. Nothing of it on a
/// close of no duplicate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CloseDuplicate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate_of: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal_preview_digest: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub request_exclusion: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<ScopeApproval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_decision: Option<CandidateDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal_action: Option<RemovalAction>,
    /// What the close leaves to change on other keys, as the keeper planned it before storing it: never asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<Box<super::PendingDuplicate>>,
}

impl CloseDuplicate {
    /// Whether it closes no duplicate.
    pub fn is_none(&self) -> bool {
        *self == Self::default()
    }

    /// Check it, of a close of task `task` as `resolution`: a duplicate closes done, of another task, and only a
    /// duplicate carries removal terms.
    fn check(&self, task: &TaskId, resolution: Resolution) -> Result<(), String> {
        let Some(original) = &self.duplicate_of else {
            return if self.is_none() {
                Ok(())
            } else {
                Err("only a close as a duplicate carries removal terms".to_owned())
            };
        };
        if original == task {
            return Err(format!("task {task} is no duplicate of itself"));
        }
        if self.pending.as_ref().is_some_and(|p| p.original != *original) {
            return Err(format!("the changes pending of a close as a duplicate of {original} follow another original"));
        }
        if resolution != Resolution::Done {
            return Err("a duplicate closes done".to_owned());
        }
        if let Some(digest) = &self.removal_preview_digest {
            super::milestone::check_preview_digest(digest)?;
        }
        self.candidate_decision.as_ref().map_or(Ok(()), CandidateDecision::check)
    }
}

/// One change of task `task`, made by `by` at `at`, under the attempt of fence `fence` when it names one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskEvent {
    pub task: TaskId,
    /// Who asked for the change: the ant, or the human, the keeper checked.
    pub by: UserId,
    pub at: DateTime<Utc>,
    /// The attempt the change was made under, which must be the live one ([`Task::check_fence`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
    /// The request the keeper stored it for ([`crate::TaskRequest::id`]): a repeat of the request, to whichever keeper,
    /// is answered with this record rather than stored again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<Uuid>,
    pub change: TaskChange,
}

/// Follows a task's log in order to tell, of each event, who it answered for and who answered: input supplied, or a
/// person wait answered, by someone other than the person the wait named ("answered for ganondorf by quang").
#[derive(Debug, Default, Clone)]
pub struct AnsweredFor {
    waited: Option<String>,
}

impl AnsweredFor {
    /// The person `event` answered for and who answered, when that is someone else; the next event of the log follows.
    pub fn next<'a>(&'a mut self, event: &'a TaskEvent) -> Option<(&'a str, &'a UserId)> {
        let by = match &event.change {
            TaskChange::WaitSet { wait } => {
                self.waited = wait.on.clone();
                return None;
            }
            TaskChange::InputSupplied { .. } => &event.by,
            TaskChange::WaitFired { answered_by: Some(by), .. } => by,
            _ => return None,
        };
        self.waited.as_deref().filter(|on| *on != by.as_str()).map(|on| (on, by))
    }
}

/// One message of a task's key in [`TASKS_BUCKET`]: an event, and the task as it left it. The last record of a key
/// is the task's state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskRecord {
    pub event: TaskEvent,
    pub task: Task,
}

impl TaskRecord {
    /// The record `bytes` hold, found at stream sequence `seq` under key `key`: of the task the key names, its fields
    /// in bounds, and its attempt fence or input wait revision settled ([`TaskRecord::settle`]).
    pub fn read(bytes: &[u8], key: &str, seq: u64) -> Result<Self, TaskRefusal> {
        let unreadable = |why: String| TaskRefusal::Unreadable { key: key.to_owned(), why };
        let mut record: Self = serde_json::from_slice(bytes).map_err(|e| unreadable(e.to_string()))?;
        record.check_key(key).map_err(|e| unreadable(e.to_string()))?;
        record.task.check().map_err(|e| unreadable(e.to_string()))?;
        record.settle(seq);
        Ok(record)
    }

    /// Check that the record, its event and its task, are of the task key `key` names.
    pub fn check_key(&self, key: &str) -> Result<(), crate::Error> {
        for id in [&self.event.task, &self.task.id] {
            if id.key() != key {
                return Err(crate::Error::ForeignTask { kind: "task record", key: id.to_string(), at: key.to_owned() });
            }
        }
        Ok(())
    }

    /// Whether applying this stored event to the preceding state reproduces this settled record's task. A record
    /// stored before [`Task::graph_seq`] existed holds none, which its replay is not held to.
    pub fn matches_replay(&self, seq: u64, prev: Option<&Task>) -> bool {
        Task::apply_stored(prev, seq, &self.event).is_ok_and(|mut task| {
            if self.task.graph_seq == 0 {
                task.graph_seq = 0;
            }
            if self.task.priority_seq == 0 {
                task.priority_seq = 0;
            }
            task.replays_as(&self.task)
        })
    }

    /// Settle the attempt fence, input wait revision, graph or priority sequence from the record's stream sequence,
    /// which it cannot hold itself.
    pub fn settle(&mut self, seq: u64) {
        if self.event.change.moves_graph() {
            self.task.graph_seq = seq;
        }
        match &self.event.change {
            TaskChange::Prioritized { .. } => self.task.priority_seq = seq,
            TaskChange::AttemptStarted { .. } => {
                if let Some(attempt) = self.task.attempt.as_mut().filter(|a| a.fence == 0) {
                    attempt.fence = seq;
                }
            }
            TaskChange::WaitSet { wait } if wait.kind == WaitKind::Input => {
                if let Some(wait) = self.task.wait.as_mut() {
                    wait.revision = Some(seq);
                }
            }
            _ => {}
        }
    }
}

impl Task {
    /// The live attempt's armed input wait, if any.
    pub fn input_wait(&self) -> Option<&Wait> {
        let attempt = self.live_attempt()?;
        self.wait.as_ref().filter(|w| {
            self.state == TaskState::Waiting && w.kind == WaitKind::Input && w.is_armed() && w.fence == attempt.fence
        })
    }

    pub(super) fn check_input_wait(&self, expected: Option<u64>) -> Result<(u64, u64), TaskRefusal> {
        let (wait, revision) = self
            .input_wait()
            .and_then(|w| Some((w, w.revision?)))
            .ok_or_else(|| self.wrong_state("no delegable input wait is armed"))?;
        if expected.is_some_and(|expected| expected != revision) {
            return Err(self.wrong_state("the input wait changed since it was read"));
        }
        Ok((wait.fence, revision))
    }

    fn set_wait(&mut self, wait: &WaitSpec, fence: u64, at: DateTime<Utc>) -> Result<(), TaskRefusal> {
        if !matches!(self.state, TaskState::Active | TaskState::Waiting) {
            return Err(self.wrong_state("only an active or waiting task parks on a wait"));
        }
        let invalid = |why: String| TaskRefusal::Invalid { why };
        wait.check().map_err(invalid)?;
        if wait.deadline <= at {
            return Err(invalid("a wait's deadline is later than its start".to_owned()));
        }
        let told_blockers = self
            .wait
            .as_ref()
            .filter(|old| {
                old.fence == fence
                    && old.kind == WaitKind::PullRequest
                    && wait.kind == WaitKind::PullRequest
                    && old.fired.as_ref().is_none_or(|f| f.outcome == WaitOutcome::Fired)
                    && self
                        .wait_pull(old.on.as_deref())
                        .zip(self.wait_pull(wait.on.as_deref()))
                        .is_some_and(|(old, new)| super::same_review_pull(old, new))
            })
            .map_or_else(Vec::new, |old| old.told_blockers.clone());
        self.wait = Some(Wait {
            standing: Vec::new(),
            gaps: Vec::new(),
            told_blockers,
            kind: wait.kind,
            on: wait.on.clone(),
            deadline: wait.deadline,
            review_target: wait.review_target.clone(),
            fence,
            set_at: at,
            revision: None,
            fired: None,
        });
        self.state = TaskState::Waiting;
        Ok(())
    }

    fn fire_wait(
        &mut self,
        outcome: WaitOutcome,
        output: Option<&str>,
        answered_by: Option<&UserId>,
        at: DateTime<Utc>,
    ) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        if outcome == WaitOutcome::Supplied {
            return Err(invalid("input is supplied by an explicit supply-input request".to_owned()));
        }
        if let Some(output) = output {
            check_text("wait's output", output, MAX_TASK_REASON).map_err(invalid)?;
        }
        let armed = self.wait.as_mut().filter(|w| w.is_armed() && self.state == TaskState::Waiting);
        let Some(wait) = armed else { return Err(self.wrong_state("no wait is armed")) };
        if wait.kind == WaitKind::Input && (outcome != WaitOutcome::Deadline || at < wait.deadline) {
            return Err(invalid("an input wait takes an explicit supply-input request or its deadline".to_owned()));
        }
        if let Some(by) = answered_by {
            if outcome != WaitOutcome::Answered || wait.kind != WaitKind::Person {
                return Err(invalid("only a person wait answered names who answered".to_owned()));
            }
            if wait.on.as_deref() == Some(by.as_str()) {
                return Err(invalid("the person waited on answers for no one".to_owned()));
            }
        }
        let supplier = answered_by.cloned();
        wait.fired = Some(WaitFiring { outcome, at, supplier, output: output.map(str::to_owned) });
        self.state = TaskState::Active;
        Ok(())
    }

    fn supply_input(&mut self, revision: u64, input: &str, by: &UserId, at: DateTime<Utc>) -> Result<(), TaskRefusal> {
        self.check_input_wait(Some(revision))?;
        let wait = self.wait.as_mut().expect("an input wait is armed");
        if at >= wait.deadline {
            return Err(self.wrong_state("the input wait's deadline passed"));
        }
        if input.trim().is_empty() {
            return Err(TaskRefusal::Invalid { why: "input is needed".to_owned() });
        }
        check_text("supplied input", input, MAX_TASK_REASON).map_err(|why| TaskRefusal::Invalid { why })?;
        wait.fired = Some(WaitFiring {
            outcome: WaitOutcome::Supplied,
            at,
            supplier: Some(by.clone()),
            output: Some(input.to_owned()),
        });
        self.state = TaskState::Active;
        Ok(())
    }

    /// The task as `event` leaves `prev`, the task before it (None before its creation), or why the change cannot be
    /// made of it: a task created twice or changed before its creation, a change under an attempt no longer live, a
    /// second live attempt, a change its state does not take, or one leaving a field out of bounds. An attempt
    /// started has fence 0 until its record is stored ([`TaskRecord::settle`]). Who may make the change, and what it
    /// does to other tasks (dependencies, readiness), are the keeper's to check ([`super::Rights`],
    /// [`super::TaskSet::check_write`]).
    pub fn apply(prev: Option<&Task>, event: &TaskEvent) -> Result<Task, TaskRefusal> {
        let invalid = |why: &str| TaskRefusal::Invalid { why: why.to_owned() };
        let Some(prev) = prev else {
            let TaskChange::Created { draft } = &event.change else {
                return Err(TaskRefusal::NoSuchTask { task: event.task.clone() });
            };
            if event.fence.is_some() {
                return Err(invalid("a task is created under no attempt"));
            }
            return draft.task(event.task.clone(), &event.by, event.at);
        };
        if prev.id != event.task {
            return Err(invalid("the event is of another task"));
        }
        if matches!(event.change, TaskChange::Created { .. }) {
            return Err(TaskRefusal::TaskExists { task: prev.id.clone() });
        }
        prev.check_fence(event.fence)?;
        if event.change.needs_fence() && event.fence.is_none() {
            return Err(invalid("a change of the live attempt names its fence"));
        }
        let mut task = prev.clone();
        task.updated_at = event.at;
        task.change(event)?;
        task.check()?;
        Ok(task)
    }

    /// The task its events make, each with the stream sequence of its record: None for no event.
    pub fn fold<'a>(events: impl IntoIterator<Item = (u64, &'a TaskEvent)>) -> Result<Option<Task>, TaskRefusal> {
        let mut task: Option<Task> = None;
        for (seq, event) in events {
            task = Some(Self::apply_stored(task.as_ref(), seq, event)?);
        }
        Ok(task)
    }

    fn apply_stored(prev: Option<&Task>, seq: u64, event: &TaskEvent) -> Result<Task, TaskRefusal> {
        let mut record = TaskRecord { event: event.clone(), task: Self::apply(prev, event)? };
        record.settle(seq);
        Ok(record.task)
    }

    /// Locate the record making a source fact continuously true through this snapshot.
    pub(super) fn source_since(
        &self,
        history: &[(u64, TaskEvent)],
        matches: impl Fn(&Task) -> bool,
    ) -> Option<(u64, DateTime<Utc>)> {
        let mut prev = None;
        let mut last = 0;
        let mut since = None;
        for (seq, event) in history {
            if *seq <= last {
                return None;
            }
            let task = Self::apply_stored(prev.as_ref(), *seq, event).ok()?;
            if matches(&task) {
                since.get_or_insert((*seq, event.at));
            } else {
                since = None;
            }
            prev = Some(task);
            last = *seq;
        }
        if prev.as_ref().is_some_and(|prev| prev.replays_as(self)) { since } else { None }
    }

    /// Whether `self`, replayed from the events, is `stored` but for the removal watches waiting to join, which the
    /// keeper keeps on the record beside the event that linked the pull request and clears with its note: no replay
    /// of the events alone makes them ([`Task::pending_removal_watches`]).
    fn replays_as(&self, stored: &Task) -> bool {
        if self.pending_removal_watches == stored.pending_removal_watches {
            return self == stored;
        }
        Task { pending_removal_watches: stored.pending_removal_watches.clone(), ..self.clone() } == *stored
    }

    pub(super) fn wrong_state(&self, why: &str) -> TaskRefusal {
        TaskRefusal::WrongState { task: self.id.clone(), state: self.state, why: why.to_owned() }
    }

    /// Refuse a change of a closed task.
    fn check_open(&self, what: &str) -> Result<(), TaskRefusal> {
        if self.state.is_closed() {
            return Err(self.wrong_state(&format!("a closed task cannot be {what}; reopen it first")));
        }
        Ok(())
    }

    /// End the live attempt, if any, as `end` at `at`, counting a miss for a lost or stalled one, and drop a wait
    /// still armed.
    fn end_attempt(&mut self, end: AttemptEnd, at: DateTime<Utc>) {
        if let Some(attempt) = self.attempt.as_mut().filter(|a| a.is_live()) {
            attempt.ended = Some(Ending { end, at });
            if end.is_miss() {
                self.misses += 1;
            }
        }
        if self.wait.as_ref().is_some_and(Wait::is_armed) {
            self.wait = None;
        }
    }

    /// End the live attempt as `lost`, counting a miss and stalling the task at the last, or as interrupted, counting
    /// none: the task is open again either way.
    fn end_cut(&mut self, lost: bool, at: DateTime<Utc>) {
        self.end_attempt(if lost { AttemptEnd::Lost } else { AttemptEnd::Interrupted }, at);
        self.state = TaskState::Open;
        if lost && self.misses >= MAX_MISSES {
            self.state = TaskState::Stalled;
            self.defer_until = None;
            self.reason = Some(format!("{} attempts ended lost or stalled", self.misses));
        }
    }

    fn unlink(&mut self, link: &Link) -> Result<(), TaskRefusal> {
        let before = self.links.len();
        self.links.retain(|l| l != link);
        if self.links.len() == before {
            return Err(TaskRefusal::Invalid { why: "the task has no such link".to_owned() });
        }
        Ok(())
    }

    fn change(&mut self, event: &TaskEvent) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        let at = event.at;
        match &event.change {
            TaskChange::Created { .. } => unreachable!("refused above"),
            TaskChange::Edited { title, body, acceptance, kind, no_trail } => {
                self.edit(title.as_ref(), body.as_ref(), acceptance.as_ref(), *kind, *no_trail)?;
            }
            TaskChange::Prioritized { priority } => {
                check_priority(*priority).map_err(invalid)?;
                self.priority = *priority;
            }
            TaskChange::AreaSet { area } => {
                if let Some(area) = area {
                    check_area(area).map_err(invalid)?;
                }
                self.area.clone_from(area);
            }
            TaskChange::Assigned { .. } | TaskChange::Recovered { .. } | TaskChange::Accepted => {
                self.change_hands(event)?;
            }
            TaskChange::DependencyAdded { dep } => {
                if self.deps.iter().any(|d| d.on == dep.on) {
                    return Err(invalid(format!("task {} depends on {} already", self.id, dep.on)));
                }
                self.deps.push(dep.clone());
            }
            TaskChange::DependencyRemoved { dep } => {
                let before = self.deps.len();
                self.deps.retain(|d| d != dep);
                if self.deps.len() == before {
                    return Err(invalid(format!("task {} has no such dependency on {}", self.id, dep.on)));
                }
            }
            TaskChange::DuplicateDepReplaced { from, to } => self.replace_duplicate_dep(from, to)?,
            TaskChange::DuplicateSettled { .. } => self.settle_duplicate()?,
            TaskChange::Deferred { until } => {
                if !matches!(self.state, TaskState::Open | TaskState::Stalled | TaskState::Deferred) {
                    return Err(self.wrong_state("only an open, stalled or deferred task is deferred"));
                }
                if *until <= at {
                    return Err(invalid("a task is deferred until a later time".to_owned()));
                }
                self.state = TaskState::Deferred;
                self.defer_until = Some(*until);
            }
            TaskChange::Undeferred => {
                if self.state != TaskState::Deferred {
                    return Err(self.wrong_state("only a deferred task is undeferred"));
                }
                self.state = TaskState::Open;
                self.defer_until = None;
            }
            TaskChange::AttemptStarted { .. }
            | TaskChange::AttemptLost
            | TaskChange::AttemptInterrupted
            | TaskChange::AttemptBranch { .. }
            | TaskChange::AttemptTrailRun { .. }
            | TaskChange::AttemptNoTrail { .. }
            | TaskChange::WaitSet { .. }
            | TaskChange::WaitFired { .. }
            | TaskChange::WaitMarked { .. }
            | TaskChange::InputSupplied { .. }
            | TaskChange::Released { .. }
            | TaskChange::Stalled { .. }
            | TaskChange::Closed { .. }
            | TaskChange::Reopened { .. } => self.change_work(event)?,
            TaskChange::Linked { link } => self.link(link)?,
            TaskChange::Unlinked { link } => self.unlink(link)?,
            TaskChange::LinkReplaced { from, to } => self.replace_link(from, to)?,
            TaskChange::ReferenceRemoved { url } => self.remove_reference(url)?,
            TaskChange::Noted { note } => check_reason(note).map_err(invalid)?,
            TaskChange::ResultResponsibility { url, action } => self.change_result_responsibility(url, action)?,
            TaskChange::ReviewAsked { head, pull_request, reviewer, round } => {
                self.ask_review(head.as_ref(), pull_request.as_ref(), reviewer.as_ref(), *round, at)?;
            }
        }
        Ok(())
    }

    fn edit(
        &mut self,
        title: Option<&String>,
        body: Option<&String>,
        acceptance: Option<&String>,
        kind: Option<TaskKind>,
        no_trail: Option<bool>,
    ) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        if title.is_none() && body.is_none() && acceptance.is_none() && kind.is_none() && no_trail.is_none() {
            return Err(invalid("no field to edit".to_owned()));
        }
        if let Some(title) = title {
            check_title(title).map_err(invalid)?;
            self.title.clone_from(title);
        }
        if let Some(body) = body {
            check_text("body", body, MAX_TASK_BODY).map_err(invalid)?;
            self.body.clone_from(body);
        }
        if let Some(acceptance) = acceptance {
            check_text("acceptance", acceptance, MAX_TASK_ACCEPTANCE).map_err(invalid)?;
            self.acceptance.clone_from(acceptance);
        }
        if let Some(kind) = kind {
            self.kind = kind;
        }
        if let Some(no_trail) = no_trail {
            self.no_trail = no_trail;
        }
        Ok(())
    }

    fn change_result_responsibility(&mut self, url: &str, action: &ResultAction) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        let owner = self.has_result_owner();
        let linked = self.links.iter().rev().find_map(|link| match link {
            Link::PullRequest { url: held, merged, .. } if held == url => Some(merged),
            _ => None,
        });
        if linked.is_some_and(|m| m.as_ref().is_some_and(super::MergedPull::is_known)) {
            return Err(invalid(format!("pull request {url} already landed")));
        }
        if self.result_responsibility.as_ref().is_some_and(|r| r.url != url) {
            let old = self.result_responsibility.take().unwrap();
            self.result_responsibilities.retain(|r| r.url != old.url);
            self.result_responsibilities.push(old);
        }
        if self.result_responsibility.is_none() {
            let position = self.result_responsibilities.iter().position(|r| r.url == url);
            self.result_responsibility = Some(position.map_or_else(
                || ResultResponsibility {
                    url: url.to_owned(),
                    handoff: None,
                    hold: None,
                    abandoned: None,
                    resumed: false,
                },
                |position| self.result_responsibilities.remove(position),
            ));
        }
        let result = self.result_responsibility.as_mut().unwrap();
        match action {
            ResultAction::Handoff { task } => {
                if task == &self.id || result.abandoned.is_some() {
                    return Err(invalid(
                        "a handoff names another task and cannot revive an abandoned result".to_owned(),
                    ));
                }
                result.handoff = Some(task.clone());
            }
            ResultAction::Hold { reason, until } => {
                check_reason(reason).map_err(invalid)?;
                if result.abandoned.is_some() || !owner {
                    return Err(invalid("a hold needs a live task with a named owner and no abandonment".to_owned()));
                }
                if *until <= self.updated_at {
                    return Err(invalid("a result hold needs a future resumption time".to_owned()));
                }
                result.hold = Some(ResultHold { reason: reason.clone(), until: *until });
                result.resumed = false;
            }
            ResultAction::Resume => {
                result.hold = None;
                result.resumed = true;
            }
            ResultAction::Abandon { reason } => {
                check_reason(reason).map_err(invalid)?;
                result.abandoned = Some(reason.clone());
            }
        }
        Ok(())
    }

    /// Open a closed or stalled task again, its misses, verdict and original starting over.
    fn reopen(&mut self, reason: Option<&String>) -> Result<(), TaskRefusal> {
        if !self.state.is_closed() && self.state != TaskState::Stalled {
            return Err(self.wrong_state("only a closed or stalled task is reopened"));
        }
        if let Some(reason) = reason {
            check_reason(reason).map_err(|why| TaskRefusal::Invalid { why })?;
        }
        self.state = TaskState::Open;
        self.misses = 0;
        self.reason = reason.cloned();
        self.verdict = None;
        self.duplicate_of = None;
        Ok(())
    }

    /// Clear what the task's close as a duplicate left pending, once the keeper has made or skipped it; refused where
    /// nothing is pending.
    fn settle_duplicate(&mut self) -> Result<(), TaskRefusal> {
        match self.pending_duplicate.take() {
            Some(_) => Ok(()),
            None => Err(TaskRefusal::Invalid { why: format!("task {} left nothing pending as a duplicate", self.id) }),
        }
    }

    /// Move `Blocks(from)` onto `to`: dropped where the task is `to` or already blocked by it, a related or
    /// discovered-from dependency on `to` becoming blocks, refused where `to` is the task's parent, a cycle.
    fn replace_duplicate_dep(&mut self, from: &TaskId, to: &TaskId) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        let blocks = |on: &TaskId| Dependency { kind: DepKind::Blocks, on: on.clone() };
        let Some(at) = self.deps.iter().position(|d| *d == blocks(from)) else {
            return Err(invalid(format!("task {} is not blocked by {from}", self.id)));
        };
        if self.deps.iter().any(|d| d.on == *to && d.kind == DepKind::ParentChild) {
            return Err(invalid(format!("task {to} is the parent of {}: blocked by it is a cycle", self.id)));
        }
        self.deps.remove(at);
        if self.id == *to {
            return Ok(());
        }
        match self.deps.iter_mut().find(|d| d.on == *to) {
            Some(dep) => dep.kind = DepKind::Blocks,
            None => self.deps.push(blocks(to)),
        }
        Ok(())
    }

    fn replace_link(&mut self, from: &Link, to: &Link) -> Result<(), TaskRefusal> {
        let invalid = |why: &str| Err(TaskRefusal::Invalid { why: why.to_owned() });
        let (Link::PullRequest { number: was, .. }, Link::PullRequest { number, .. }) = (from, to) else {
            return invalid("only a pull request link is replaced, by one");
        };
        if was != number {
            return invalid("a pull request link is replaced by one of the same number");
        }
        let Some(at) = self.links.iter().position(|link| link == from) else {
            return invalid("the task has no such link");
        };
        if self.links.iter().enumerate().any(|(i, link)| i != at && link.covers(to)) {
            return invalid("the task has that link already");
        }
        self.links[at] = to.clone();
        Ok(())
    }

    fn link(&mut self, link: &Link) -> Result<(), TaskRefusal> {
        if self.links.iter().any(|linked| linked.covers(link)) {
            return Err(TaskRefusal::Invalid { why: "the task has that link already".to_owned() });
        }
        // A pull request's merge is recorded on its link, not beside it.
        let recorded = match link {
            Link::PullRequest { url, number, merged: Some(_) } => self.links.iter_mut().find(
                |linked| matches!(linked, Link::PullRequest { url: u, number: n, .. } if u == url && n == number),
            ),
            _ => None,
        };
        match recorded {
            Some(linked) => *linked = link.clone(),
            None => self.links.push(link.clone()),
        }
        Ok(())
    }

    fn remove_reference(&mut self, url: &str) -> Result<(), TaskRefusal> {
        check_reference_url(url).map_err(|why| TaskRefusal::Invalid { why })?;
        let before = self.links.len();
        self.links.retain(|link| link.reference_url() != Some(url));
        if self.links.len() == before {
            self.links.retain(|link| !matches!(link, Link::PullRequest { url: u, merged: None, .. } if u == url));
        }
        if self.links.len() == before {
            let merged = self.links.iter().any(|link| matches!(link, Link::PullRequest { url: u, .. } if u == url));
            let why = if merged {
                "the pull request link with that URL records a merge, which stays"
            } else {
                "the task has no reference or pull request link with that URL"
            };
            return Err(TaskRefusal::Invalid { why: why.to_owned() });
        }
        Ok(())
    }

    /// Ask the review again, for the wait set at `round` on the head `head`, in the pull request `pull_request`: a
    /// closed review opens again unless it reviewed that same head.
    fn ask_review(
        &mut self,
        head: Option<&String>,
        pull_request: Option<&String>,
        reviewer: Option<&Assignee>,
        round: DateTime<Utc>,
        at: DateTime<Utc>,
    ) -> Result<(), TaskRefusal> {
        let Some(review) = self.review.as_mut() else {
            return Err(TaskRefusal::Invalid { why: format!("task {} is no review of the board's policy", self.id) });
        };
        for (what, text) in [("head under review", head), ("pull request url", pull_request)] {
            text.map_or(Ok(()), |text| check_field(what, text)).map_err(|why| TaskRefusal::Invalid { why })?;
        }
        if matches!(reviewer, Some(Assignee::Team { .. })) {
            return Err(TaskRefusal::Invalid { why: "a review must name an ant or human reviewer".to_owned() });
        }
        let reassigned = reviewer.is_some() && self.assignee.as_ref() != reviewer;
        let same = !reassigned
            && match (review.pull_request.as_ref(), pull_request) {
                (Some(old), Some(new)) => super::same_review_pull(old, new),
                (old, new) => old == new,
            }
            && head.is_some()
            && review.head.as_ref().is_some_and(|old| head.is_some_and(|new| old.eq_ignore_ascii_case(new)));
        review.head = head.cloned();
        review.pull_request = pull_request.cloned();
        review.round = round;
        if reassigned {
            self.end_attempt(AttemptEnd::Released, at);
            self.assignee = reviewer.cloned();
        }
        if reassigned || (self.state.is_closed() && !same) {
            self.state = TaskState::Open;
            self.misses = 0;
            self.verdict = None;
            self.reason = Some(match head {
                Some(head) => format!("asked again for the head {head}"),
                None => "asked again".to_owned(),
            });
        }
        Ok(())
    }

    /// Make `event`'s change of who works on the task: an assignment, which also takes it out of triage and out of
    /// `stalled`, its misses counted again from none, or its acceptance out of triage.
    fn change_hands(&mut self, event: &TaskEvent) -> Result<(), TaskRefusal> {
        let accepted = Some(Acceptance { by: event.by.clone(), at: event.at });
        match &event.change {
            TaskChange::Assigned { to, recoverable } => {
                self.check_open("assigned")?;
                if let Some(attempt) = self.live_attempt()
                    && !to.as_ref().is_some_and(|to| to.is_ant(&attempt.ant))
                {
                    return Err(self.wrong_state(&format!("{} is on it; release it first", attempt.ant)));
                }
                self.assignee.clone_from(to);
                self.recoverable = *recoverable;
                if self.in_triage() {
                    self.accepted = accepted;
                }
                if self.state == TaskState::Stalled {
                    self.state = TaskState::Open;
                    self.misses = 0;
                    self.reason = None;
                }
            }
            TaskChange::Recovered { reason } => {
                check_reason(reason).map_err(|why| TaskRefusal::Invalid { why })?;
                if !self.recoverable {
                    return Err(self.wrong_state("only a recoverable assignment goes back to the pool"));
                }
                if self.state != TaskState::Open || self.live_attempt().is_some() {
                    return Err(self.wrong_state("only an open task with no live attempt goes back to the pool"));
                }
                self.assignee = None;
                self.recoverable = false;
                self.reason = Some(reason.clone());
            }
            TaskChange::Accepted => {
                if !self.in_triage() {
                    return Err(TaskRefusal::Invalid { why: format!("task {} is not in triage", self.id) });
                }
                self.accepted = accepted;
            }
            _ => unreachable!("a change of hands"),
        }
        Ok(())
    }

    /// Make `event`'s change of the task's work: its attempts, waits, releases, stalls and closes.
    fn change_work(&mut self, event: &TaskEvent) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        let at = event.at;
        match &event.change {
            TaskChange::AttemptStarted { ant, thread, machine, trails, channel, .. } => {
                self.start(ant, (thread, channel.as_ref()), machine, *trails, at)?;
            }
            TaskChange::AttemptLost | TaskChange::AttemptInterrupted => {
                self.end_cut(event.change == TaskChange::AttemptLost, at);
            }
            TaskChange::AttemptBranch { branch } => {
                check_field("branch name", &branch.name).map_err(invalid)?;
                let attempt = self.attempt.as_mut().expect("a live attempt: its fence was checked");
                attempt.branch = Some(branch.clone());
            }
            TaskChange::AttemptTrailRun { run } => self.link_run(run)?,
            TaskChange::AttemptNoTrail { reason } => {
                check_no_trail(reason).map_err(invalid)?;
                let attempt = self.attempt.as_mut().expect("a live attempt: its fence was checked");
                if !attempt.lacks_trail() {
                    return Err(invalid("the live attempt is already exempt or has met its trail rule".to_owned()));
                }
                attempt.no_trail = Some(NoTrail { reason: reason.clone(), untrusted: self.untrusted });
            }
            TaskChange::WaitSet { wait } => {
                let fence = event.fence.expect("a change of the live attempt names its fence");
                self.set_wait(wait, fence, at)?;
            }
            TaskChange::WaitFired { outcome, output, answered_by } => {
                self.fire_wait(*outcome, output.as_deref(), answered_by.as_ref(), at)?;
            }
            TaskChange::WaitMarked { blockers } => {
                Wait::check_blockers(WaitKind::PullRequest, blockers).map_err(invalid)?;
                let waiting = self.state == TaskState::Waiting;
                let wrong = self.wrong_state("no pull request wait is armed");
                let wait = self
                    .wait
                    .as_mut()
                    .filter(|w| w.is_armed() && w.kind == WaitKind::PullRequest && waiting)
                    .ok_or(wrong)?;
                wait.told_blockers.clone_from(blockers);
            }
            TaskChange::InputSupplied { revision, input } => {
                self.supply_input(*revision, input, &event.by, at)?;
            }
            TaskChange::Released { reason, to } => {
                self.check_open("released")?;
                check_reason(reason).map_err(invalid)?;
                self.end_attempt(AttemptEnd::Released, at);
                self.assignee.clone_from(to);
                self.recoverable = false;
                self.state = TaskState::Open;
                self.defer_until = None;
                self.reason = Some(reason.clone());
            }
            TaskChange::Stalled { reason, .. } => {
                self.check_open("stalled")?;
                check_reason(reason).map_err(invalid)?;
                self.end_attempt(AttemptEnd::Stalled, at);
                self.state = TaskState::Stalled;
                self.defer_until = None;
                self.reason = Some(reason.clone());
            }
            TaskChange::Closed { resolution, reason, verdict, duplicate } => {
                self.check_open("closed")?;
                check_reason(reason).map_err(invalid)?;
                duplicate.check(&self.id, *resolution).map_err(invalid)?;
                self.check_verdict(*resolution, *verdict).map_err(invalid)?;
                self.check_trail(event.fence, *resolution)?;
                self.end_attempt(resolution.end(), at);
                self.state = resolution.state();
                self.defer_until = None;
                self.reason = Some(reason.clone());
                self.verdict = *verdict;
                self.duplicate_of.clone_from(&duplicate.duplicate_of);
                self.pending_duplicate.clone_from(&duplicate.pending);
            }
            TaskChange::Reopened { reason } => self.reopen(reason.as_ref())?,
            _ => unreachable!("a change of the task's fields"),
        }
        Ok(())
    }

    /// Link the trail run `run` to the live attempt, once, keeping the first [`MAX_TRAIL_RUNS`].
    fn link_run(&mut self, run: &RunId) -> Result<(), TaskRefusal> {
        let attempt = self.attempt.as_mut().expect("a live attempt: its fence was checked");
        if attempt.trail_runs.contains(run) {
            return Err(TaskRefusal::Invalid { why: format!("the trail run {run} is linked to the attempt already") });
        }
        if attempt.trail_runs.len() < MAX_TRAIL_RUNS {
            attempt.trail_runs.push(run.clone());
        }
        Ok(())
    }

    /// Refuse a close as done made under the live attempt at `fence` that has not met its trail rule. A close made
    /// under no attempt, a human's, is never refused for want of a trail.
    fn check_trail(&self, fence: Option<u64>, resolution: Resolution) -> Result<(), TaskRefusal> {
        let attempt = fence.and(self.attempt.as_ref().filter(|a| a.is_live()));
        if resolution == Resolution::Done && attempt.is_some_and(Attempt::lacks_trail) {
            return Err(TaskRefusal::TrailNeeded { task: self.id.clone() });
        }
        Ok(())
    }

    /// Check the verdict of a close as `resolution`: a review closed as done carries one, a review closed as failed,
    /// not made, none, and no other kind any.
    fn check_verdict(&self, resolution: Resolution, verdict: Option<ReviewVerdict>) -> Result<(), String> {
        match (self.kind, resolution, verdict) {
            (TaskKind::Review, Resolution::Done, Some(_)) | (TaskKind::Review, Resolution::Failed, None) => Ok(()),
            (TaskKind::Review, Resolution::Done, None) => Err(format!(
                "task {} is a review: closed as done, it carries its verdict, approve or changes, the reason saying \
                 what to change for changes",
                self.id
            )),
            (TaskKind::Review, Resolution::Failed, Some(_)) => Err(format!(
                "task {} is a review: closed as failed, it was not made and carries no verdict; to ask for changes, \
                 close it as done with the verdict changes",
                self.id
            )),
            (kind, _, Some(_)) => {
                Err(format!("task {} is a {}: only a review carries a verdict", self.id, kind.as_str()))
            }
            (_, _, None) => Ok(()),
        }
    }

    /// Start an attempt of `ant` on `thread`, from `machine`'s daemon, under the trail rule `trails`, of an open task or
    /// a deferred one whose time came: one assigned to the ant, or in a pool (none or a team), which the ant takes. A
    /// thread new to the task starts in `channel`; one it had keeps its own.
    fn start(
        &mut self,
        ant: &UserId,
        (thread, channel): (&ThreadId, Option<&ChannelId>),
        machine: &Machine,
        trails: AttemptTrails,
        at: DateTime<Utc>,
    ) -> Result<(), TaskRefusal> {
        if let Some(live) = self.live_attempt() {
            return Err(TaskRefusal::LiveAttempt { task: self.id.clone(), fence: live.fence });
        }
        let due = match self.state {
            TaskState::Open => true,
            TaskState::Deferred => self.defer_until.is_none_or(|until| until <= at),
            _ => false,
        };
        if !due {
            return Err(self.wrong_state("only an open task, or a deferred one whose time came, is started"));
        }
        match &self.assignee {
            None | Some(Assignee::Team { .. }) => self.assignee = Some(Assignee::Ant { ant: ant.clone() }),
            Some(Assignee::Ant { ant: assigned }) if assigned == ant => {}
            Some(other) => return Err(self.wrong_state(&format!("it is assigned to {other}, not {ant}"))),
        }
        let assignee = Assignee::Ant { ant: ant.clone() };
        if self.thread_for(&assignee) != Some(thread) {
            self.threads.retain(|t| t.assignee != assignee);
            self.threads.push(TaskThread { assignee, thread: thread.clone(), channel: channel.cloned() });
            if self.threads.len() > MAX_TASK_THREADS {
                self.threads.remove(0);
            }
        }
        self.attempt = Some(Attempt {
            fence: 0,
            ant: ant.clone(),
            thread: thread.clone(),
            machine: machine.clone(),
            started_at: at,
            branch: None,
            ended: None,
            trails,
            trail_runs: Vec::new(),
            no_trail: None,
        });
        self.attempts += 1;
        self.state = TaskState::Active;
        self.defer_until = None;
        self.reason = None;
        self.wait = None;
        Ok(())
    }
}
