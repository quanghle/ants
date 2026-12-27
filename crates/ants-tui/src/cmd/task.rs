//! Shared clap values for task.
use ants_proto::*;
use chrono::{DateTime, Utc};
use clap::Subcommand;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum TaskCommand {
    /// Create a task on a board, or as the next child of --parent, which then waits for it; the keeper picks its id.
    Create(Box<CreateArgs>),
    /// Change a task's title, body, acceptance or kind, or whether its attempts need a trail; the attempts started
    /// after take a change of the trail flag.
    Update(Box<UpdateArgs>),
    /// Add a labeled HTTPS reference to a task.
    AddReference {
        /// The task.
        id: TaskId,
        /// A short name for the reference.
        label: String,
        /// The absolute HTTPS URL.
        url: String,
    },
    /// Remove a labeled reference from a task by its exact URL; with no reference of it, the unmerged pull request link
    /// of it, linked by mistake.
    RemoveReference {
        /// The task.
        id: TaskId,
        /// The URL as shown on the task.
        url: String,
    },
    /// Show a task: its fields, its trail flag, dependencies, children, attempt with its trail rule and trail runs or
    /// reason for none, wait and links, and why it is not ready.
    Show {
        /// The task: `sq-1rm`, `sq-1rm.2`.
        id: TaskId,
        /// One JSON object: the task (its `no_trail` flag, and its attempt's `trails` rule, `trail_runs` and
        /// `no_trail` reason among its fields), the stream sequence of its last record as `last`, why it is not
        /// ready as `why`, `trail_gate` (the reason development is blocked, or null) and the `blockers` naming it.
        #[arg(long)]
        json: bool,
    },
    /// List the tasks of every board, or of --board, by id: those not closed, or with --all every one.
    List {
        #[command(flatten)]
        filter: Filter,
        /// Closed tasks too.
        #[arg(long, conflicts_with = "state")]
        all: bool,
        /// Only the tasks in this state: open, active, waiting, stalled, deferred, done or failed.
        #[arg(long, value_name = "STATE", value_parser = crate::tasks::parse_state)]
        state: Option<TaskState>,
        /// One JSON object per task, with the stream sequence of its last record as `last`.
        #[arg(long)]
        json: bool,
    },
    /// List the ready tasks, in the ready order every reader shares: priority, then age, then id. A task is ready
    /// when it is open, not deferred, with no open blocker and no open child.
    Ready {
        #[command(flatten)]
        filter: Filter,
        /// One JSON object per task, in the ready order.
        #[arg(long)]
        json: bool,
    },
    /// Say every reason a task is not ready, or that it is, and, from the keeper, whether its board's focus holds it
    /// or where it ranks once ready.
    Why {
        /// The task.
        id: TaskId,
        /// One JSON object: the task's `id`, whether it is `ready`, the `reasons` it is not, `trail_gate`
        /// (the reason development is blocked, or null), the `blockers` naming it and `keeper`, the keeper's
        /// projection with its board's focus hold and dispatch rank (null when it cannot be read), and
        /// `keeper_error`, why it could not be read (null when it was, or the credentials may not ask it).
        #[arg(long)]
        json: bool,
    },
    /// Assign a task to an ant, a team (any of its ants may pull it) or a human, or with --no-assignee to none, back
    /// to its board's pool.
    Assign {
        /// The task.
        id: TaskId,
        /// Who: `NAME` (a team when a team holds the name, a human when a human does, else an ant), or `ant:NAME`,
        /// `team:NAME`, `human:NAME`.
        #[arg(value_name = "WHO", required_unless_present = "no_assignee")]
        who: Option<crate::tasks::Who>,
        /// Leave the task unassigned, in its board's pool.
        #[arg(long, conflicts_with = "who")]
        no_assignee: bool,
        /// Mark the assignment to an ant recoverable: ready and unstarted past its assigned clock while the ant is
        /// held, at its cap or served by no daemon, the task goes back to its board's pool once. Without it, the
        /// assignment is pinned: assigning again to the same ant clears the mark.
        #[arg(long, conflicts_with = "no_assignee")]
        recoverable: bool,
    },
    /// Add a dependency to a task: another task, on any board, that blocks it (it is not ready while that one is open)
    /// or is related to it.
    AddDependency {
        /// The task that depends.
        id: TaskId,
        /// The task it depends on.
        on: TaskId,
        /// blocks (the default) or related.
        #[arg(long, value_name = "KIND", value_parser = crate::tasks::parse_dep_kind, default_value = "blocks")]
        kind: DepKind,
    },
    /// Remove a dependency of a task, of the kind it was added with.
    RemoveDependency {
        /// The task that depends.
        id: TaskId,
        /// The task it depends on.
        on: TaskId,
        /// blocks (the default) or related.
        #[arg(long, value_name = "KIND", value_parser = crate::tasks::parse_dep_kind, default_value = "blocks")]
        kind: DepKind,
    },
    /// Leave an open or stalled task until a time: no daemon starts it before.
    Defer {
        /// The task.
        id: TaskId,
        /// Until when: a duration from now (`2h`, `3d`) or an RFC 3339 time.
        #[arg(value_name = "UNTIL", value_parser = crate::tasks::parse_time)]
        until: DateTime<Utc>,
    },
    /// Make a deferred task open again now.
    Undefer {
        /// The task.
        id: TaskId,
    },
    /// Close a task as done, or with --failed as failed, with a reason; any live attempt ends so.
    Close {
        /// The task.
        id: TaskId,
        /// Why it is closed, up to 2000 characters.
        #[arg(long, value_name = "TEXT")]
        reason: String,
        /// Close it as failed rather than done; a failed blocker blocks nothing. A review closed as failed was not
        /// made.
        #[arg(long, conflicts_with = "verdict")]
        failed: bool,
        /// A review's verdict, closing it as done: approve, or changes with --reason saying what to change. Needed
        /// on a review closed as done, refused on any other kind.
        #[arg(long, value_name = "VERDICT", value_parser = crate::tasks::parse_verdict)]
        verdict: Option<ReviewVerdict>,
        #[command(flatten)]
        duplicate: DuplicateArgs,
    },
    /// Accept a task of untrusted origin out of its board lead's triage, as the lead or a human: it is then due as any
    /// other task. Assigning it accepts it too.
    Accept {
        /// The task.
        id: TaskId,
    },
    /// Hand a result pull request to a live task with a named owner; required before an override.
    Handoff {
        id: TaskId,
        target: TaskId,
        /// The linked pull request; defaults to the latest result.
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Hold a result with its owner and a condition for resumption.
    Hold {
        id: TaskId,
        #[arg(long, value_name = "TEXT")]
        reason: String,
        #[arg(long, value_name = "UNTIL", value_parser = crate::tasks::parse_time)]
        until: DateTime<Utc>,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Resume a held result; never merges or bypasses reviews.
    Resume {
        id: TaskId,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Explicitly abandon a result; abandonment is not landing.
    Abandon {
        id: TaskId,
        #[arg(long, value_name = "TEXT")]
        reason: String,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Open a closed or stalled task again; a stalled task's count of attempts ended lost or stalled starts over.
    Reopen {
        /// The task.
        id: TaskId,
        /// Why, up to 2000 characters.
        #[arg(long, value_name = "TEXT")]
        reason: Option<String>,
    },
    /// Show every change of a task, oldest first: who made it, when, and under which attempt.
    History {
        /// The task.
        id: TaskId,
        /// One JSON object per change: the stream sequence of its record as `seq`, and the `event`.
        #[arg(long)]
        json: bool,
    },
    /// Supply missing input as the named person. Resume the live attempt on its task thread.
    SupplyInput {
        /// The task waiting on input.
        id: TaskId,
        /// The path or other input, up to 2000 characters, kept in the task's log.
        #[arg(value_name = "TEXT")]
        input: String,
        /// Use the revision from a wait notice or task show; otherwise target the current input wait.
        #[arg(long)]
        wait_revision: Option<u64>,
    },
}

/// Which tasks a listing shows.
#[derive(clap::Args, Debug, Default, Clone, PartialEq, Eq)]
pub struct Filter {
    /// Only the tasks of this board.
    #[arg(long, value_name = "BOARD")]
    pub board: Option<BoardPrefix>,
    /// Only the tasks assigned to this ant, team or human.
    #[arg(long, value_name = "NAME", value_parser = crate::cmd::parse_ant, conflicts_with = "unassigned")]
    pub assignee: Option<UserId>,
    /// Only the tasks assigned to none.
    #[arg(long)]
    pub unassigned: bool,
}

impl Filter {
    pub fn keeps(&self, task: &ants_proto::Task) -> bool {
        self.board.as_ref().is_none_or(|b| task.id.board() == *b)
            && self.assignee.as_ref().is_none_or(|a| task.assignee.as_ref().is_some_and(|t| t.user() == a))
            && (!self.unassigned || task.assignee.is_none())
    }
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct CreateArgs {
    /// One line of up to 200 characters.
    pub title: String,
    /// The board: its prefix, such as `sq`. Needed without --parent.
    #[arg(long, value_name = "BOARD", required_unless_present = "parent")]
    pub board: Option<BoardPrefix>,
    /// Create it as the next child of this task, `sq-1rm.N`, which waits for it.
    #[arg(long, value_name = "ID")]
    pub parent: Option<TaskId>,
    /// What the work is, up to 16000 characters.
    #[arg(long, value_name = "TEXT")]
    pub body: Option<String>,
    /// What must hold for it to be done, up to 4000 characters.
    #[arg(long, value_name = "TEXT")]
    pub acceptance: Option<String>,
    /// task, bug, review, decision or epic.
    #[arg(long, value_name = "KIND", value_parser = crate::tasks::parse_kind, default_value = "task")]
    pub kind: TaskKind,
    /// 0 (the highest) to 4.
    #[arg(long, short = 'p', value_name = "N", default_value_t = 2, value_parser = clap::value_parser!(u8).range(0..=4))]
    pub priority: u8,
    /// The area of work, which an ant's capabilities name to pull it from its team's pool: 1-64 of a-z, 0-9 and '-'.
    #[arg(long, value_name = "AREA")]
    pub area: Option<String>,
    /// Who works on it, as `ants task assign` names it; none leaves it in its board's pool.
    #[arg(long, value_name = "WHO")]
    pub assign: Option<crate::tasks::Who>,
    /// A task that blocks it: it is not ready while that one is open (repeatable, or comma-separated).
    #[arg(long = "blocked-by", value_name = "ID", value_delimiter = ',')]
    pub blocked_by: Vec<TaskId>,
    /// The task it was found while working on, which informs only.
    #[arg(long = "discovered-from", value_name = "ID")]
    pub discovered_from: Option<TaskId>,
    /// A related task, which informs only (repeatable, or comma-separated).
    #[arg(long, value_name = "ID", value_delimiter = ',')]
    pub related: Vec<TaskId>,
    /// Create it deferred until then: a duration from now (`2h`, `3d`) or an RFC 3339 time.
    #[arg(long, value_name = "UNTIL", value_parser = crate::tasks::parse_time)]
    pub defer_until: Option<DateTime<Utc>>,
    /// Exempt its attempts from the trail rule: neither development nor `task_done` done waits for a trail run or a
    /// reason for none.
    #[arg(long)]
    pub no_trail: bool,
    /// Mark the assignment to an ant recoverable: ready and unstarted past its assigned clock while the ant is held, at
    /// its cap or served by no daemon, the task goes back to its board's pool once.
    #[arg(long, requires = "assign")]
    pub recoverable: bool,
    /// Add it to the scope of this milestone once created, as `ants milestone scope-add` does.
    #[arg(long, value_name = "MILESTONE")]
    pub milestone: Option<MilestoneId>,
}

/// A close as a duplicate of another task, and the terms of its leaving a milestone the original is not in.
#[derive(clap::Args, Debug, Clone, Default, PartialEq, Eq)]
pub struct DuplicateArgs {
    /// Close it, as done, as a duplicate of this task: what it blocks and its open parents wait on the original
    /// instead, and in its milestone the original takes its place, or it leaves by the removal rules.
    #[arg(long, value_name = "ID", conflicts_with_all = ["failed", "verdict"])]
    pub duplicate_of: Option<TaskId>,
    /// The digest of the approved preview of its leaving the milestone (`sha256:…`), as `ants milestone remove
    /// MILESTONE ID --preview` shows it: needed when the original takes no place in that milestone.
    #[arg(long, value_name = "DIGEST", requires = "duplicate_of")]
    pub preview_digest: Option<String>,
    /// Ask that its open pull requests stay out of the release; it proves nothing left out.
    #[arg(long, requires = "preview_digest")]
    pub request_exclusion: bool,
    /// Approve its leaving the frozen milestone for its board, as one who acts for it.
    #[arg(long, requires = "preview_digest")]
    pub approve: bool,
    /// Void its board's pinned candidate, naming it VERSION@COMMIT, for the close's reason.
    #[arg(long, value_name = "VERSION@COMMIT", value_parser = crate::cmd::milestone::parse_candidate, requires = "preview_digest")]
    pub void_candidate: Option<(String, String)>,
}

impl DuplicateArgs {
    /// What the close carries, by `by` at `now`, for `reason`.
    pub fn terms(self, reason: &str, by: &UserId, now: DateTime<Utc>) -> CloseDuplicate {
        CloseDuplicate {
            duplicate_of: self.duplicate_of,
            removal_preview_digest: self.preview_digest,
            request_exclusion: self.request_exclusion,
            approval: self.approve.then(|| ScopeApproval { by: by.clone(), at: now }),
            candidate_decision: self.void_candidate.map(|(version, commit)| CandidateDecision {
                version,
                commit,
                by: by.clone(),
                at: now,
                reason: reason.to_owned(),
            }),
            removal_action: None,
            pending: None,
        }
    }
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
#[command(group = clap::ArgGroup::new("change").multiple(true).required(true))]
pub struct UpdateArgs {
    /// The task.
    pub id: TaskId,
    /// One line of up to 200 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    pub title: Option<String>,
    /// What the work is, up to 16000 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    pub body: Option<String>,
    /// What must hold for it to be done, up to 4000 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    pub acceptance: Option<String>,
    /// task, bug, review, decision or epic.
    #[arg(long, value_name = "KIND", value_parser = crate::tasks::parse_kind, group = "change")]
    pub kind: Option<TaskKind>,
    /// Exempt its attempts from the trail rule, from the next attempt on.
    #[arg(long, group = "change", conflicts_with = "trail")]
    pub no_trail: bool,
    /// Clear --no-trail: its attempts need a trail again, unless the colony or the ant says optional.
    #[arg(long, group = "change")]
    pub trail: bool,
    /// Add it to the scope of this milestone, as `ants milestone scope-add` does.
    #[arg(long, value_name = "MILESTONE", group = "change")]
    pub milestone: Option<MilestoneId>,
}

impl UpdateArgs {
    /// The change asked for, if any but the milestone.
    pub fn change(self) -> Option<TaskChange> {
        let no_trail = match (self.no_trail, self.trail) {
            (true, _) => Some(true),
            (_, true) => Some(false),
            _ => None,
        };
        let edited = self.title.is_some()
            || self.body.is_some()
            || self.acceptance.is_some()
            || self.kind.is_some()
            || no_trail.is_some();
        edited.then_some(TaskChange::Edited {
            title: self.title,
            body: self.body,
            acceptance: self.acceptance,
            kind: self.kind,
            no_trail,
        })
    }
}
