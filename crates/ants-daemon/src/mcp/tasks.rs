//! The task tools: `task` reads and changes the tasks of the boards
//! ([`ants_proto::Task`]), and `task_wait`, `task_done` and `task_release` declare where the task in hand stands, the
//! three ways a turn on a thread holding a task ends (requirement ants-r0ilb.11, [`TURN_END_RULE`]). Each change is a
//! [`TaskRequest`] asked of the keeper as the ant ([`Keeping`]), which decides who may make it; a refusal, or no keeper
//! answering, reaches the model as a sentence saying what to do next ([`refused`]). Writes are refused on an untrusted
//! thread, as the other tools refuse theirs, and on the thread of an attempt, live or ended, at a task of untrusted origin, which
//! creates tasks only into triage, all but the attempt's own declarations ([`Hub::writer_trust`]).
//!
//! The task in hand is the one whose live attempt works on the calling session's thread, as the queue tells
//! ([`Stores::due`]): its entry names the attempt's fence, which the declaration names. A declaration may name another
//! task the ant holds, parked or running on another thread, by its id: the fence is then that task's entry's.
//!
//! [`TURN_END_RULE`]: crate::tasks::note::TURN_END_RULE

use ants_proto::{
    Assignee, Requester, TaskChange, TaskId, TaskOp, TaskOutcome, TaskRefusal, TaskRequest, ThreadId, UserId,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;

use self::show::{refused, silent};
use super::Hub;
use super::tools::{Tools, text};
use crate::stream::reading::Reading;
use crate::tasks::Stores;
use crate::tasks::keeper::Keeping;
use crate::tasks::waits::Deadlines;

mod action;
mod blocked;
mod declare;
mod held;
pub(super) mod milestone;
mod show;
mod trust;

pub(super) use trust::{UntrustedAttempt, WriterTrust};

/// Where the task tools read the tasks and ask for their changes: the keeper in `ants signer` for a daemon with
/// credentials, else the daemon's own keeper, opened at the first change asked and shared with its dispatcher
/// ([`Keeping`]).
#[derive(Clone)]
pub struct TaskAccess {
    stores: Stores,
    keeping: Keeping,
    pub(super) ant: Option<UserId>,
    /// How long a wait lasts when `task_wait` names no deadline.
    deadlines: Deadlines,
    /// Where the questions this ant asked are read back, for `show`; None where they cannot be.
    questions: Option<QuestionReads>,
}

/// The stream the questions an ant asked are read back from, and how the daemon reads it.
#[derive(Clone)]
pub struct QuestionReads {
    pub js: async_nats::jetstream::Context,
    pub ant: UserId,
    pub reading: Reading,
    /// With `behalf`, what verifies that an answer given on behalf of a human is the human's.
    pub humans: crate::people::humans::Registry,
    pub behalf: crate::people::behalf::Records,
}

impl TaskAccess {
    /// Reading `stores` and asking for changes through `keeping`, its waits lasting the default [`Deadlines`].
    pub fn new(stores: Stores, keeping: Keeping) -> Self {
        Self { stores, keeping, ant: None, deadlines: Deadlines::default(), questions: None }
    }

    /// Its waits lasting `deadlines` when `task_wait` names none.
    #[must_use]
    pub fn lasting(self, deadlines: Deadlines) -> Self {
        Self { deadlines, ..self }
    }

    /// Reading the questions the ant asked back through `reads`, to list those open on a task's threads.
    #[must_use]
    pub fn asking(self, reads: QuestionReads) -> Self {
        Self { questions: Some(reads), ..self }
    }

    /// Reading `stores` and asking `ants signer` on `client`.
    pub fn signer(stores: Stores, client: async_nats::Client) -> Self {
        Self::new(stores, Keeping::signer(client))
    }

    /// Reading `stores` and keeping the log of `js` itself, as a daemon without credentials does.
    pub fn local(
        stores: Stores,
        client: async_nats::Client,
        js: async_nats::jetstream::Context,
        js_domain: Option<ants_proto::JsDomain>,
    ) -> Self {
        Self::new(stores, Keeping::local(client, js, js_domain))
    }

    pub(super) fn stores(&self) -> &Stores {
        &self.stores
    }

    /// The keeper's answer to `request`, None when none answered within [`ants_proto::TASKADM_WAIT`].
    async fn ask(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
        self.keeping.ask(request).await
    }
}

impl super::Mcp {
    /// Leave the refusal in the task log before the daemon settles the wake.
    pub(crate) async fn stall_unsupported(&self, thread: &ThreadId, reason: &str) -> Result<(), String> {
        let attempt = self.task_attempt(thread).ok_or("no task attempt was taken up by this turn")?;
        let change = TaskChange::Stalled { reason: reason.to_owned(), focus_seq: None };
        let op = TaskOp::Change { task: attempt.task.clone(), change };
        self.hub.ask_task(thread, op, Some(attempt.fence)).await.map(drop)
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskArgs {
    /// `list` (without `board`, what this ant holds and what is due to it, and the boards; with `board`, its tasks),
    /// `show` a task with its latest events, `create` one, `assign` one, `note` on one, `add_reference` or
    /// `remove_reference` on one, `add_dependency` or `remove_dependency` on one, `supply_input` to a parked attempt,
    /// `why` one is not ready or is held, `close` one as a duplicate of another, `handoff` to `on`, `hold` with
    /// `reason` and `deadline`, `resume` or `abandon` with `reason` for its result, or `no_trail`, for an attempt at a
    /// task of untrusted origin only, to record why no saved trail serves it, before development.
    action: String,
    /// The task, such as `sq-1rm.2`: for every action other than list and create.
    #[serde(default)]
    task: Option<String>,
    /// The board, by its prefix such as `sq`: for list, and for create without `parent`.
    #[serde(default)]
    board: Option<String>,
    /// list: also the closed tasks.
    #[serde(default)]
    all: bool,
    /// create: one line.
    #[serde(default)]
    title: Option<String>,
    /// create: what the work is.
    #[serde(default)]
    body: Option<String>,
    /// create: what must hold for the task to be done.
    #[serde(default)]
    acceptance: Option<String>,
    /// create: `task` (the default), `bug`, `review`, `decision` or `epic`.
    #[serde(default)]
    kind: Option<String>,
    /// create: 0 (the highest) to 4; 2 by default.
    #[serde(default)]
    priority: Option<u8>,
    /// create: the area of work, which the capabilities of the ants pulling it from a pool name.
    #[serde(default)]
    area: Option<String>,
    /// create and assign: an ant, a team or a human by name (`me` for this ant; `ant:`, `team:` or `human:` say
    /// which). Omitted, a new task is unassigned and an assigned one goes back to its board's pool.
    #[serde(default)]
    assignee: Option<String>,
    /// create and assign: mark the assignment to an ant recoverable: ready and unstarted past its assigned clock while
    /// the ant is held, at its cap or served by no daemon, the task goes back to its board's pool once. Without it an
    /// assignment is pinned, and assigning again clears the mark.
    #[serde(default)]
    recoverable: bool,
    /// create: the task the new one is a child of, on its board.
    #[serde(default)]
    parent: Option<String>,
    /// create: the tasks that block the new one until they close.
    #[serde(default)]
    blocked_by: Vec<String>,
    /// create: the task whose work turned the new one up.
    #[serde(default)]
    discovered_from: Option<String>,
    /// add_dependency and remove_dependency: the task `task` depends on, on whichever board it is.
    #[serde(default)]
    on: Option<String>,
    /// add_dependency and remove_dependency: `blocks` (the default: `task` is not ready while `on` is open) or
    /// `related`.
    #[serde(default)]
    dependency: Option<String>,
    /// note: the note, kept in the task's log.
    #[serde(default)]
    note: Option<String>,
    /// add_reference: the displayed name of the reference.
    #[serde(default)]
    label: Option<String>,
    /// add_reference and remove_reference: the absolute HTTPS URL, matched exactly when removing.
    #[serde(default)]
    url: Option<String>,
    /// supply_input: the missing input (a path or other text of up to 2000 characters), kept in the task's log.
    #[serde(default)]
    input: Option<String>,
    /// supply_input: the wait revision shown by `task show` or in its notice; if omitted, read the current wait.
    #[serde(default)]
    wait_revision: Option<u64>,
    /// no_trail: why no saved trail serves this attempt at a task of untrusted origin, up to 500 characters; a
    /// trusted attempt is refused and links a run instead. close: why it is a duplicate.
    #[serde(default)]
    reason: Option<String>,
    /// create: add the new task to the scope of this milestone (`ms-…`), as milestone(action: "scope_add") does.
    #[serde(default)]
    milestone: Option<String>,
    /// close: the task `task` duplicates. It closes as done: what it blocks and its open parents wait on the original
    /// instead, and in its milestone the original takes its place, or it leaves by the removal rules.
    #[serde(default)]
    duplicate_of: Option<String>,
    /// close: the digest of the approved preview of its leaving its milestone (`sha256:…`), as
    /// milestone(action: "removal_preview") returns it: needed when the original takes no place in that milestone.
    #[serde(default)]
    removal_preview_digest: Option<String>,
    /// close: ask that its open pull requests stay out of the release; it proves nothing left out.
    #[serde(default)]
    request_exclusion: bool,
    /// hold: the future resumption time (duration or RFC 3339).
    #[serde(default)]
    deadline: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskWait {
    /// What the task waits on: `task` (another task closing), `pull_request`, `ci_run`, `command` (a background
    /// command of this session exiting), `person` (only the named person replying on the task thread, or answering its question there), `input`
    /// (missing input the named person or a board lead can explicitly supply), `time`, or `review` (the reviews the
    /// board's review policy names, which the keeper creates as children of the task and assigns). Use `person`
    /// for personal decisions, not `input`. Check recorded decisions in `task show` and ask any still-open question on
    /// the attempt's thread before setting the wait. An approval of a pull request is a `review` wait, never a `person` one.
    kind: String,
    /// What it waits on: a task's id, a pull request's URL (GitHub, Forgejo or the colony's forge, stored as
    /// `https://HOST/ACCOUNT/REPO#N`, a `/pulls/N` or `/pull/N` page of it rewritten so), a CI run's
    /// URL (GitHub or Forgejo Actions, the colony's forge `https://HOST/ACCOUNT/REPO/runs/ID`, or what the colony's trail ci-run
    /// reads; a URL of the colony's forge starts with its base URL, scheme, host and port alike, `http://` for a forge
    /// served so, and one of another origin is refused), a background command's name or part of its command line (none: every command the turn leaves running), a
    /// person's name, the commit under review; none for a time, or for the task's own pull request:
    /// the latest linked as its result, as the daemon links the draft pull request it opens at the turn's end with
    /// `publish = "draft-pr"`. On review, a new commit asks the reviews closed again, the same commit keeps their
    /// verdicts, and none asks every closed review again. A named command not tracked on this thread is refused;
    /// use a `time` wait for work running outside the session.
    #[serde(default)]
    on: Option<String>,
    /// On a pull request named by `on`: whether it is the task's result, linked to the task, whose merge then closes
    /// the task as done with no turn, unless its acceptance asks for work after the merge.
    #[serde(default)]
    result: bool,
    /// On review: the URL of the pull request under review (GitHub, Forgejo or the colony's forge), linked to the task as its result
    /// first, so its reviews name it, unless one linked after it is still open; by default the latest linked that the
    /// colony's forge does not hold closed without landing.
    #[serde(default)]
    pull_request: Option<String>,
    /// When the wait gives up and the task is this ant's again: a duration from now (`90m`, `2h`, `3d`) or an RFC
    /// 3339 time; by default 3d on a task or a pull request, 2h on a CI run, 1d on a person or input, as the daemon's config
    /// sets; on review as on a task. A wait on a time fires then, and needs it.
    #[serde(default)]
    deadline: Option<String>,
    /// The task, when not the one this thread holds: one this ant holds on another thread.
    #[serde(default)]
    task: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskDone {
    /// Why the task is done, or why it failed: what was done, and where (a branch, a pull request).
    reason: String,
    /// `done` (the default) or `failed`. On a review, `failed` says the review could not be made.
    #[serde(default)]
    resolution: Option<String>,
    /// A review's verdict with `done`: `approve`, or `changes` with the reason saying what to change. Needed on a
    /// review closed as done, refused on any other kind.
    #[serde(default)]
    verdict: Option<String>,
    /// The task, when not the one this thread holds: one this ant holds on another thread.
    #[serde(default)]
    task: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskRelease {
    /// Why this ant leaves the task: what stands in the way, and what was done so far.
    reason: String,
    /// Whom to release it to: by default the requester's lead for a task another ant asked of this one, else none,
    /// back to the board's pool.
    #[serde(default)]
    to: Option<String>,
    /// The task, when not the one this thread holds: one this ant holds on another thread.
    #[serde(default)]
    task: Option<String>,
}

/// A task's id as the tools take it.
fn task_id(id: &str) -> Result<TaskId, String> {
    id.trim().parse().map_err(|e| format!("{e}"))
}

/// A value named by its wire name, such as a task's kind or a wait's.
fn named<T: serde::de::DeserializeOwned>(what: &str, value: &str, names: &str) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::String(value.trim().to_owned()))
        .map_err(|_| format!("{value}: a {what} is {names}"))
}

/// A time as the tools take it: a duration from `now`, or an RFC 3339 time.
fn time(text: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let text = text.trim();
    if let Ok(duration) = ants_proto::duration::parse(text) {
        return chrono::TimeDelta::from_std(duration).map(|d| now + d).map_err(|e| format!("{text}: {e}"));
    }
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| format!("{text}: give a duration from now, such as 2h or 3d, or an RFC 3339 time"))
}

impl Hub {
    fn task_access(&self) -> Result<&TaskAccess, String> {
        self.tasks.get().ok_or_else(|| "this daemon serves no task board".to_owned())
    }

    /// Ask the keeper for `op` as the ant from `thread`, under the attempt of `fence` if given: the task changed, or
    /// a sentence saying why not and what to do.
    async fn ask_task(&self, thread: &ThreadId, op: TaskOp, fence: Option<u64>) -> Result<TaskId, String> {
        self.ask_task_as(thread, op, fence, fence.is_some()).await.map(|(task, _)| task)
    }

    /// [`Self::ask_task`], a refusal of an attempt ended meanwhile telling that nothing was declared when `declaring`.
    async fn ask_task_as(
        &self,
        thread: &ThreadId,
        op: TaskOp,
        fence: Option<u64>,
        declaring: bool,
    ) -> Result<(TaskId, u64), String> {
        let mut request = TaskRequest::new(&Requester::Ant(self.ant.clone()), op);
        request.fence = fence;
        request.thread_id = Some(thread.clone());
        self.ask_task_request(&request, declaring).await
    }

    async fn ask_task_request(&self, request: &TaskRequest, declaring: bool) -> Result<(TaskId, u64), String> {
        let outcome = self.ask_task_outcome(request).await?;
        self.settled(request, outcome, declaring)
    }

    async fn ask_task_outcome(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>, String> {
        self.task_access()?.ask(request).await.map_err(|e| format!("the change was not asked: {e:#}"))
    }

    /// The task and record `outcome` of `request` stored, or the sentence saying why it was not.
    fn settled(
        &self,
        request: &TaskRequest,
        outcome: Option<TaskOutcome>,
        declaring: bool,
    ) -> Result<(TaskId, u64), String> {
        match outcome {
            Some(TaskOutcome::Applied { task, last }) => Ok((task, last)),
            Some(TaskOutcome::Changed { task }) => {
                Err(format!("task {task} changed meanwhile, so nothing changed: `task show {task}`, then call again"))
            }
            Some(TaskOutcome::Refused { refusal })
                if matches!(&request.op, TaskOp::Change { change: TaskChange::InputSupplied { .. }, .. })
                    && matches!(refusal, TaskRefusal::NotAllowed { .. }) =>
            {
                Err(refusal.to_string())
            }
            Some(TaskOutcome::Refused { refusal }) => Err(refused(&refusal, declaring)),
            Some(_) => Err("unexpected blocker ledger answer to a task change".to_owned()),
            None => Err(silent(request.task())),
        }
    }

    /// Whom `name` names: `me` this ant; `ant:`, `team:` or `human:` say which; else a human of the bus, a team of
    /// the directory, or an ant.
    async fn assignee(&self, name: &str) -> Result<Assignee, String> {
        let user = |name: &str| -> Result<UserId, String> {
            name.trim().trim_start_matches('@').parse().map_err(|e| format!("{e}"))
        };
        let name = name.trim();
        if name == "me" {
            return Ok(Assignee::Ant { ant: self.ant.clone() });
        }
        match name.split_once(':') {
            Some(("ant", ant)) => return Ok(Assignee::Ant { ant: user(ant)? }),
            Some(("team", team)) => return Ok(Assignee::Team { team: user(team)? }),
            Some(("human", human)) => return Ok(Assignee::Human { human: user(human)? }),
            Some((kind, _)) => return Err(format!("{kind}: name an ant:, team: or human:")),
            None => {}
        }
        let id = user(name)?;
        if id == self.ant {
            return Ok(Assignee::Ant { ant: id });
        }
        if self.humans.is_human(&id) {
            return Ok(Assignee::Human { human: id });
        }
        let directory = crate::teams::read_quickly(&self.task_access()?.stores.teams).await;
        if directory.is_some_and(|d| d.is_team(&id)) {
            return Ok(Assignee::Team { team: id });
        }
        Ok(Assignee::Ant { ant: id })
    }
}

#[tool_router(router = tasks_router, vis = "pub(super)")]
impl Tools {
    #[tool(description = "The task board: tasks of a project's board, assigned to ants, teams or humans and started \
        by the daemons. `action` is `list` (without `board`, what this ant holds and what is due to it, and the \
        boards; with `board`, its open tasks, `all` for the closed too), `show` (a task, its references, attempt, wait \
        and latest events), `why` (every reason a task is not ready, and the keeper's milestone focus hold or \
        dispatch rank), `create` (on `board`, or as a child of `parent`: `title`, `body`, `acceptance`, `kind`, \
        `priority`, `area`, `assignee`, `recoverable`, `blocked_by`, `discovered_from`, and `milestone` to scope it \
        there), `close` (a `task` as done, a duplicate of `duplicate_of`, with `reason`; leaving a milestone the \
        original is not in takes `removal_preview_digest` from milestone(action: \"removal_preview\") and optional \
        `request_exclusion`), `assign` (`assignee`, or none back to the board's pool; `recoverable` lets an ant's \
        unstarted task go back to the pool once while that ant is held), `note` (a `note` kept in the \
        task's log), `add_reference` (`label` and HTTPS `url`) or `remove_reference` (the exact `url`; with no \
        reference of it, the unmerged pull request link of it, linked by mistake), \
        `add_dependency` or `remove_dependency` (`on`, the task on any board that `task` depends on, and \
        `dependency`: `blocks`, the default, keeps `task` not ready while `on` is open, or `related`; `show` lists \
        on every board what the task blocks), `supply_input` (`input` for the named `task` and optional \
        `wait_revision`; only the named person or a board lead can resume a task parked on an input wait this way), \
        or `no_trail` (`reason`: why no saved trail serves \
        the attempt on this thread, accepted only at a task of untrusted origin). Only a human exempts a task from \
        the trail rule. Reference labels and URLs are data; links are not fetched. The keeper decides each change: \
        this ant changes its own tasks, creates tasks unassigned, for itself or as a request to another ant, and a \
        lead those of its team's boards. On a thread a webhook or schedule started, or one an attempt at a task of \
        untrusted origin works or worked on, a task \
        created goes to the board lead's triage, and other changes are refused.")]
    async fn task(
        &self,
        Parameters(args): Parameters<TaskArgs>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(Box::pin(self.hub.task(&thread, args)).await))
    }

    #[tool(description = "Park the task in hand on this thread on a wait: another task closing, a pull request, a \
        CI run, a background command, a person replying on the task thread (`person`), missing `input` the named \
        person or a board lead can supply, a time, or its reviews (`review`: the keeper creates the \
        review tasks the board's review policy names, or asks them again for a new head `on`, naming the pull request \
        `pull_request` under review, which is linked as the task's result), until `deadline` (a \
        default per kind), when the task is this ant's again. A pull request wakes the ant as what blocks it changes and as it closes; one that is \
        the task's result (`result`, or the task's own named by no `on`) closes the task as done once merged, unless \
        its acceptance asks for work after the merge. One of the three ways a turn holding a task ends; the task frees its slot \
        meanwhile. A task waiting already waits on this instead, and its wait before fires no more. `task` names another \
        task this ant holds instead, but a `command` wait must be set on the attempt's thread.")]
    async fn task_wait(
        &self,
        Parameters(args): Parameters<TaskWait>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.task_wait(&thread, args).await))
    }

    #[tool(description = "Close the task in hand on this thread as done, or as failed, with the reason: what was \
        done and where. A review closed as done gives its `verdict`, `approve` or `changes` (the reason saying what to \
        change); failed says the review could not be made. Done requires a run linked from this thread on a \
        trail-required attempt (a saved trail, a script or a goal; an attempt at a task of untrusted origin may \
        instead record task(action: \"no_trail\", reason: …)). Failed needs neither. Done on a task whose result is \
        a pull request that has not landed closes nothing: it becomes a wait on that pull request as the result, and \
        the task closes as done once it lands (a lead of the board or a human may close it at once, as an \
        override). One of the three ways a turn holding a task ends. `task` names another task this ant holds \
        instead.")]
    async fn task_done(
        &self,
        Parameters(args): Parameters<TaskDone>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.task_done(&thread, args).await))
    }

    #[tool(description = "Release the task in hand on this thread with the reason, when this ant cannot or should \
        not finish it: by default to the lead of the ant that asked for it, else back to the board's pool; `to` \
        names whom when this ant may choose. One of the three ways a turn holding a task ends. `task` names another \
        task this ant holds instead.")]
    async fn task_release(
        &self,
        Parameters(args): Parameters<TaskRelease>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.task_release(&thread, args).await))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_durations_from_now_or_rfc3339() {
        let now = Utc::now();
        assert_eq!(time("2h", now).unwrap(), now + chrono::TimeDelta::hours(2));
        assert_eq!(time("2026-12-02T09:00:00Z", now).unwrap().to_rfc3339(), "2026-12-02T09:00:00+00:00");
        assert!(time("soon", now).unwrap_err().contains("RFC 3339"));
    }
}
