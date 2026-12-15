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

use std::fmt::Write as _;

use ants_client::tasks::TaskHistory;
use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    Assignee, BoardPrefix, DepKind, Dependency, DueReason, Envelope, Link, NotReady, NoticeKind, Requester, Resolution,
    ReviewVerdict, Rights, RunId, TASKADM_WAIT, Task, TaskChange, TaskDraft, TaskDue, TaskEvent, TaskId, TaskKind,
    TaskOp, TaskOutcome, TaskRefusal, TaskRequest, TaskSet, ThreadId, UserId, WaitKind, WaitSpec,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;

use super::Hub;
use super::tools::{Tools, text};
use crate::stream::reading::Reading;
use crate::tasks::Stores;
use crate::tasks::gate::AttemptGate;
use crate::tasks::keeper::Keeping;
use crate::tasks::note::UNTRUSTED_TEXT;
use crate::tasks::waits::Deadlines;
use crate::tasks::waits::checker::pull_request::{PullRef, is_result, link, waited_on};

/// How many tasks `task list` shows of a board.
const MAX_LISTED: usize = 50;
/// How many of a task's latest events `task show` shows.
const MAX_EVENTS: usize = 10;
/// Why a change of the tasks is refused on an untrusted thread.
const UNTRUSTED: &str = "this thread is untrusted: a webhook or schedule started it, or the trail run whose step it \
                         answers; tasks are only created from it, into the board lead's triage, and changed only from \
                         trusted threads, and read from any";

/// An attempt at a task of untrusted origin on a thread, live or ended ([`Hub::untrusted_attempt`]): the origin a trail
/// run started there takes, and why, for a refusal to say.
pub(super) struct UntrustedAttempt {
    pub(super) origin: Origin,
    pub(super) why: String,
}

/// Whether a thread is trusted for the writes of the task and team tools ([`Hub::writer_trust`]).
pub(super) enum WriterTrust {
    Trusted,
    /// The thread is untrusted: a webhook or schedule started it, or the trail run whose step it answers.
    Thread,
    /// An attempt at a task of untrusted origin works or worked on the trusted thread, or whether one does cannot be
    /// read.
    Attempt(UntrustedAttempt),
}

/// Why a change of the tasks other than the attempt's own declarations is refused on the thread of `attempt`.
fn untrusted_attempt(attempt: &UntrustedAttempt) -> String {
    format!(
        "{}, so this thread is untrusted: tasks are only created from it, into the board lead's triage, and changed \
         only from trusted threads, and read from any; an attempt working here still declares where its own task \
         stands with task_wait, task_done or task_release",
        attempt.why
    )
}

/// Where the task tools read the tasks and ask for their changes: the keeper in `ants signer` for a daemon with
/// credentials, else the daemon's own keeper, opened at the first change asked and shared with its dispatcher
/// ([`Keeping`]).
#[derive(Clone)]
pub struct TaskAccess {
    stores: Stores,
    keeping: Keeping,
    /// How long a wait lasts when `task_wait` names no deadline.
    deadlines: Deadlines,
    /// Where the questions this ant asked are read back, for `show`; None where they cannot be.
    questions: Option<QuestionReads>,
}

/// How far back `task show` looks for the questions an ant asked on a task's threads.
const QUESTIONS_SINCE: std::time::Duration = std::time::Duration::from_hours(24 * 30);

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
        Self { stores, keeping, deadlines: Deadlines::default(), questions: None }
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

    /// The keeper's answer to `request`, None when none answered within [`TASKADM_WAIT`].
    pub(super) fn stores(&self) -> &Stores {
        &self.stores
    }

    async fn ask(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
        self.keeping.ask(request).await
    }
}

impl super::Mcp {
    /// Leave the refusal in the task log before the daemon settles the wake.
    pub(crate) async fn stall_unsupported(&self, thread: &ThreadId, reason: &str) -> Result<(), String> {
        let attempt = self.task_attempt(thread).ok_or("no task attempt was taken up by this turn")?;
        let change = TaskChange::Stalled { reason: reason.to_owned() };
        let op = TaskOp::Change { task: attempt.task.clone(), change };
        self.hub.ask_task(thread, op, Some(attempt.fence)).await.map(drop)
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskArgs {
    /// `list` (without `board`, what this ant holds and what is due to it, and the boards; with `board`, its tasks),
    /// `show` a task with its latest events, `create` one, `assign` one, `note` on one, `add_reference` or
    /// `remove_reference` on one, `add_dependency` or `remove_dependency` on one, `supply_input` to a parked attempt, `why` one is not ready, or `no_trail`, for an
    /// attempt at a task of untrusted origin only, to record why no saved trail serves it, before development.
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
    /// trusted attempt is refused and links a run instead.
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TaskWait {
    /// What the task waits on: `task` (another task closing), `pull_request`, `ci_run`, `command` (a background
    /// command of this session exiting), `person` (only the named person replying on the task thread, or answering its question there), `input`
    /// (missing input the named person or a board lead can explicitly supply), `time`, or `review` (the reviews the
    /// board's review policy names, which the keeper creates as children of the task and assigns). Use `person`
    /// for personal decisions, not `input`; an approval of a pull request is a `review` wait, never a `person` one.
    kind: String,
    /// What it waits on: a task's id, a pull request's URL (GitHub, Forgejo or the colony's forge, stored as
    /// `https://HOST/ACCOUNT/REPO#N`, a `/pulls/N` or `/pull/N` page of it rewritten so), a CI run's
    /// URL (GitHub or Forgejo Actions, the colony's forge `https://HOST/ACCOUNT/REPO/runs/ID`, or what the colony's trail ci-run
    /// reads), a background command's name or part of its command line (none: every command the turn leaves running), a
    /// person's name, the commit under review; none for a time, or for the task's own pull request:
    /// the latest linked as its result, as the daemon links the draft pull request it opens at the turn's end with
    /// `publish = "draft-pr"`. On review, a new commit asks the reviews closed again, the same commit keeps their
    /// verdicts, and none asks every closed review again.
    #[serde(default)]
    on: Option<String>,
    /// On a pull request named by `on`: whether it is the task's result, linked to the task, whose merge then closes
    /// the task as done with no turn, unless its acceptance asks for work after the merge.
    #[serde(default)]
    result: bool,
    /// On review: the URL of the pull request under review (GitHub, Forgejo or the colony's forge), linked to the task as its result
    /// first, so its reviews name it; by default the latest linked.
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

    /// Refuse a change of the tasks from `thread` unless it handles a message and is trusted, a live attempt at a
    /// task of untrusted origin working there making it untrusted ([`Hub::writer_trust`]).
    async fn may_write(&self, thread: &ThreadId) -> Result<(), String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are changed only while one is")?;
        match self.writer_trust(thread, &current).await? {
            WriterTrust::Trusted => Ok(()),
            WriterTrust::Thread => Err(UNTRUSTED.to_owned()),
            WriterTrust::Attempt(attempt) => Err(untrusted_attempt(&attempt)),
        }
    }

    /// Refuse a declaration from `thread` unless it handles a message and the thread itself is trusted, whatever the
    /// origin of the task its attempt works on: [`Self::may_declare`] then checks the task declared for.
    async fn may_write_thread(&self, thread: &ThreadId) -> Result<(), String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are changed only while one is")?;
        if self.trusted(thread, &current).await? { Ok(()) } else { Err(UNTRUSTED.to_owned()) }
    }

    /// Refuse a declaration of `held`, the task in hand, from `thread`, a trusted thread ([`Self::may_write_thread`]):
    /// the attempt working on `thread` declares where its own task stands whatever that task's origin, never refused
    /// for want of reading it, while one naming another task this ant holds is refused where a live attempt at a task
    /// of untrusted origin works, as any other change is.
    async fn may_declare(&self, thread: &ThreadId, held: &TaskDue) -> Result<(), String> {
        if held.thread.as_ref() == Some(thread) {
            return Ok(());
        }
        match self.untrusted_attempt(thread).await {
            Some(attempt) => Err(untrusted_attempt(&attempt)),
            None => Ok(()),
        }
    }

    /// Why a task created from `thread` is of untrusted origin, None when it is not: refused unless the thread handles
    /// a message, and untrusted when the thread is, or when a live attempt at a task of untrusted origin works there
    /// ([`Hub::writer_trust`]), the task then going to the board lead's triage.
    async fn may_create(&self, thread: &ThreadId) -> Result<Option<String>, String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are created only while one is")?;
        Ok(match self.writer_trust(thread, &current).await? {
            WriterTrust::Trusted => None,
            WriterTrust::Thread => Some("this thread is untrusted".to_owned()),
            WriterTrust::Attempt(attempt) => Some(attempt.why),
        })
    }

    /// Whether `thread`, handling `current`, is trusted for the writes of the task and team tools: untrusted when the
    /// thread is ([`Hub::trusted`]), or when a live attempt at a task of untrusted origin works there, or whether one
    /// does cannot be read ([`Hub::untrusted_attempt`]), as for a trail run started there ([`Hub::run_origin`]).
    pub(super) async fn writer_trust(&self, thread: &ThreadId, current: &Envelope) -> Result<WriterTrust, String> {
        Ok(match self.run_origin(thread, current).await? {
            (_, Some(attempt)) => WriterTrust::Attempt(attempt),
            (origin, None) if !origin.trusted() => WriterTrust::Thread,
            _ => WriterTrust::Trusted,
        })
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
        let outcome = self.task_access()?.ask(request).await.map_err(|e| format!("the change was not asked: {e:#}"))?;
        self.settled(request, outcome, declaring)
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

    /// Record the branch of the thread `held`'s attempt works on, and whether it holds commits its remote lacks,
    /// before a declaration ends or parks the attempt (requirement ants-r0ilb.23); a failure only logs, refusing no
    /// declaration.
    async fn record_branch(&self, held: &TaskDue) {
        let (Some(worktrees), Some(thread)) = (self.worktrees.get(), held.thread.as_ref()) else { return };
        let Some(branch) = worktrees.attempt_branch(thread).await else { return };
        let op = TaskOp::Change { task: held.task.clone(), change: TaskChange::AttemptBranch { branch } };
        if let Err(e) = self.ask_task(thread, op, held.fence).await {
            tracing::debug!(task = %held.task, %thread, error = e, "recording the branch of the attempt");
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

    /// The entry of the task the ant holds that a declaration acts on: `task` when named, else the one whose live
    /// attempt works on `thread`.
    async fn in_hand(&self, thread: &ThreadId, task: Option<&str>) -> Result<TaskDue, String> {
        let attempt = self.task_attempt(thread);
        let held = match task {
            None => self.held_on(thread).await?.ok_or_else(|| {
                "no task is in hand on this thread: no live attempt of this ant works here, so there is nothing to \
                 declare; `task` names one this ant holds on another thread (`task list` lists them)"
                    .to_owned()
            })?,
            Some(id) => {
                let id = task_id(id)?;
                self.held(|d| d.task == id).await?.ok_or_else(|| {
                    format!(
                        "{} holds no live attempt at task {id}, so there is nothing to declare for it: `task list` lists \
                         what this ant holds",
                        self.ant
                    )
                })?
            }
        };
        if let Some(attempt) = attempt
            && (held.thread.as_ref() == Some(thread) || held.task == attempt.task)
            && (held.task != attempt.task || held.fence != Some(attempt.fence))
        {
            return Err(format!("the attempt at task {} has ended meanwhile; nothing to retry", attempt.task));
        }
        Ok(held)
    }

    /// The entry of the task whose live attempt works on `thread`, if this ant holds one.
    async fn held_on(&self, thread: &ThreadId) -> Result<Option<TaskDue>, String> {
        self.held(|d| d.thread.as_ref() == Some(thread)).await
    }

    /// The first entry of a live attempt this ant holds that `wanted` picks.
    async fn held(&self, wanted: impl Fn(&TaskDue) -> bool) -> Result<Option<TaskDue>, String> {
        let access = self.task_access()?;
        let due = access.stores.due(&self.ant).await.map_err(|e| format!("cannot read this ant's tasks: {e:#}"))?;
        Ok(due.into_iter().find(|d| d.fence.is_some() && wanted(d)))
    }

    /// Link to the attempt the turn started under, not an attempt that took over the thread while the run started.
    pub(super) async fn link_trail_run(&self, thread: &ThreadId, attempt: Option<&AttemptGate>, run: &RunId) -> String {
        let Some(attempt) = attempt else { return String::new() };
        let change = TaskChange::AttemptTrailRun { run: run.clone() };
        let op = TaskOp::Change { task: attempt.task.clone(), change };
        match self.ask_task_as(thread, op, Some(attempt.fence), false).await {
            Ok((task, _)) => format!(" It is linked to the live attempt at task {task} on this thread, as its trail."),
            Err(e) => {
                tracing::warn!(task = %attempt.task, %thread, %run, error = e, "linking a trail run to its attempt");
                format!(
                    " The run is not linked to the attempt at task {}: {e}. Run run_trail again from the live \
                     attempt.",
                    attempt.task
                )
            }
        }
    }

    /// What makes a trail run started from `thread`, a trusted thread, untrusted (decision ants-ck040, C4): a live
    /// attempt of this ant at a task of untrusted origin working there, or one the ant was woken for there before, live
    /// or not, as the session holds its text ([`Settled::untrusted_task`]). The run then takes a webhook's origin by the
    /// task's creator, the webhook that created it or the ant that passed its text on (a task keeps no origin of
    /// its own, only its creator and the thread it was created on), as a run started on a webhook's thread would.
    /// When either cannot be read, a webhook's origin by this ant, failing closed. None when no such attempt works or
    /// worked there.
    ///
    /// [`Settled::untrusted_task`]: crate::provider::origins::Settled::untrusted_task
    pub(super) async fn untrusted_attempt(&self, thread: &ThreadId) -> Option<UntrustedAttempt> {
        let webhook = |user: UserId| Origin { by: Starter::Webhook { user }, channel: None };
        let unread = |e: String| {
            tracing::warn!(%thread, error = e, "reading whether a task of untrusted origin is worked on the thread");
            Some(UntrustedAttempt {
                origin: webhook(self.ant.clone()),
                why: format!("whether this thread works on a task of untrusted origin cannot be read ({e})"),
            })
        };
        if let Some(access) = self.tasks.get() {
            let held = match self.held_on(thread).await {
                Ok(held) => held,
                Err(e) => return unread(e),
            };
            if let Some(held) = held {
                match read_task(access, &held.task).await {
                    Ok(TaskHistory { task, .. }) if task.untrusted => {
                        return Some(UntrustedAttempt {
                            why: format!("this thread works on task {}, of untrusted origin", task.id),
                            origin: webhook(task.created_by),
                        });
                    }
                    Ok(_) => {}
                    Err(e) => return unread(e),
                }
            }
        }
        let earlier = match self.settled_of(thread).await {
            Ok(settled) => settled.and_then(|s| s.untrusted_task),
            Err(e) => return unread(format!("{e:#}")),
        };
        let (task, by) = match earlier {
            Some(worked) => (worked.task, worked.created_by),
            None => {
                let attempt = self.task_attempt(thread)?;
                (attempt.task.clone(), attempt.untrusted_by.clone()?)
            }
        };
        Some(UntrustedAttempt {
            why: format!("this thread worked on task {task}, of untrusted origin"),
            origin: webhook(by),
        })
    }

    /// What `task` does: `action` read or changed.
    async fn task(&self, thread: &ThreadId, args: TaskArgs) -> Result<String, String> {
        let access = self.task_access()?;
        let action = args.action.trim().to_owned();
        let needed = || args.task.as_deref().ok_or(format!("{action} names the task (`task`)")).and_then(task_id);
        match action.as_str() {
            "list" => match args.board.as_deref() {
                None => self.held_and_due(access).await,
                Some(board) => {
                    let board: BoardPrefix = board.trim().parse().map_err(|e| format!("{e}"))?;
                    list_board(access, &board, args.all).await
                }
            },
            "show" => {
                let id = needed()?;
                let history = read_task(access, &id).await?;
                Ok(show_with_details(
                    &history,
                    dependents(access, &id),
                    Box::pin(open_questions(access, &history.task)),
                    std::time::Duration::from_secs(3),
                )
                .await)
            }
            "why" => {
                let id = needed()?;
                why(access, &id).await
            }
            "create" => {
                let untrusted = self.may_create(thread).await?;
                self.create(thread, args, untrusted.as_deref()).await
            }
            "assign" => {
                let id = needed()?;
                self.may_write(thread).await?;
                let to = match args.assignee.as_deref() {
                    Some(name) => Some(self.assignee(name).await?),
                    None => None,
                };
                let change = TaskChange::Assigned { to: to.clone() };
                let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
                Ok(match to {
                    Some(to) => format!("Task {task} is assigned to {to}."),
                    None => format!("Task {task} is assigned to none: it is back in its board's pool."),
                })
            }
            "note" => {
                let id = needed()?;
                let note = args.note.filter(|n| !n.trim().is_empty()).ok_or("note takes the note (`note`)")?;
                self.may_write(thread).await?;
                let task = self.ask_task(thread, TaskOp::Change { task: id, change: TaskChange::Noted { note } }, None);
                Ok(format!("Noted on task {}.", task.await?))
            }
            "add_reference" | "remove_reference" => {
                let id = needed()?;
                self.may_write(thread).await?;
                let url = args.url.ok_or_else(|| format!("{action} takes `url`"))?;
                let (change, verb) = if action == "add_reference" {
                    let label = args.label.ok_or("add_reference takes `label`")?;
                    (TaskChange::Linked { link: Link::Reference { label, url } }, "added to")
                } else {
                    (TaskChange::ReferenceRemoved { url }, "removed from")
                };
                let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
                Ok(format!("Reference {verb} task {task}."))
            }
            "add_dependency" | "remove_dependency" => self.task_dependency(thread, &action, args).await,
            "supply_input" => {
                let id = needed()?;
                let input = args.input.filter(|text| !text.trim().is_empty()).ok_or("supply_input takes `input`")?;
                self.may_write(thread).await?;
                let task = access
                    .stores
                    .last(&id)
                    .await
                    .map_err(|e| format!("cannot read task {id}: {e:#}"))?
                    .ok_or_else(|| refused(&TaskRefusal::NoSuchTask { task: id }, false))?;
                let mut request =
                    TaskRequest::supply_input(&Requester::Ant(self.ant.clone()), &task, args.wait_revision, input)
                        .map_err(|why| refused(&why, false))?;
                request.thread_id = Some(thread.clone());
                let (task, _) = self.ask_task_request(&request, false).await?;
                Ok(format!("Input supplied to task {task}. Its attempt resumes on the task thread."))
            }
            "no_trail" => self.task_no_trail(thread, args).await,
            other => Err(format!(
                "{other}: the action is list, show, create, assign, note, add_reference, remove_reference, \
                 add_dependency, remove_dependency, supply_input, why or no_trail"
            )),
        }
    }

    /// `task add_dependency` or `remove_dependency`: `args.task` made to depend on `args.on`, or no more.
    async fn task_dependency(&self, thread: &ThreadId, action: &str, args: TaskArgs) -> Result<String, String> {
        let id = args.task.as_deref().ok_or_else(|| format!("{action} names the task (`task`)")).and_then(task_id)?;
        let on = args
            .on
            .as_deref()
            .ok_or_else(|| format!("{action} names the task depended on (`on`)"))
            .and_then(task_id)?;
        let kind = match args.dependency.as_deref() {
            None => DepKind::Blocks,
            Some(name) => {
                DepKind::named_for_change(name).ok_or_else(|| format!("{name}: a dependency is blocks or related"))?
            }
        };
        self.may_write(thread).await?;
        let dep = Dependency { kind, on: on.clone() };
        let (change, verb) = if action == "add_dependency" {
            (TaskChange::DependencyAdded { dep }, "now depends on")
        } else {
            (TaskChange::DependencyRemoved { dep }, "no longer depends on")
        };
        let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
        let kind = if kind == DepKind::Blocks { "blocked by it" } else { "related to it" };
        Ok(format!("Task {task} {verb} {on} ({kind})."))
    }

    async fn task_no_trail(&self, thread: &ThreadId, args: TaskArgs) -> Result<String, String> {
        if args.task.is_some() {
            return Err("no_trail applies only to the attempt on this thread; leave out `task`".to_owned());
        }
        self.may_write_thread(thread).await?;
        let attempt = self.task_attempt(thread).ok_or("no live task attempt was taken up by this turn")?;
        let held = read_task(self.task_access()?, &attempt.task).await?;
        if !held.task.untrusted {
            return Err(crate::tasks::note::no_trail_refused(&attempt.task));
        }
        let reason = args.reason.ok_or("no_trail takes the reason no trail serves (`reason`)")?;
        let op = TaskOp::Change {
            task: attempt.task.clone(),
            change: TaskChange::AttemptNoTrail { reason: reason.trim().to_owned() },
        };
        let task = self.ask_task(thread, op, Some(attempt.fence)).await?;
        Ok(format!("Recorded no_trail for the live attempt at task {task}. Development tools are now eligible."))
    }

    /// `task create`, of untrusted origin when `untrusted` says why: it then names no assignee and no parent, and goes
    /// to the board lead's triage ([`ants_proto::UNTRUSTED_CREATE`]).
    async fn create(&self, thread: &ThreadId, args: TaskArgs, untrusted: Option<&str>) -> Result<String, String> {
        if let Some(why) = untrusted
            && (args.assignee.is_some() || args.parent.is_some())
        {
            return Err(format!(
                "{why}, so a task created from it goes to the board lead's triage: leave out `assignee` and \
                 `parent`, the lead assigns it from there"
            ));
        }
        let untrusted = untrusted.is_some();
        let title = args.title.filter(|t| !t.trim().is_empty()).ok_or("create takes a title (`title`)")?;
        let parent = args.parent.as_deref().map(task_id).transpose()?;
        let board: BoardPrefix = match (args.board.as_deref(), &parent) {
            (Some(board), Some(parent)) if board.trim() != parent.board().as_str() => {
                return Err(format!("the parent {parent} is on board {}, not {}", parent.board(), board.trim()));
            }
            (_, Some(parent)) => parent.board(),
            (Some(board), None) => board.trim().parse().map_err(|e| format!("{e}"))?,
            (None, None) => return Err("create names the board (`board`) or the parent (`parent`)".to_owned()),
        };
        let mut draft = TaskDraft::new(title, args.priority.unwrap_or(2));
        draft.body = args.body.unwrap_or_default();
        draft.acceptance = args.acceptance.unwrap_or_default();
        if let Some(kind) = &args.kind {
            draft.kind = named::<TaskKind>("kind", kind, "task, bug, review, decision or epic")?;
        }
        draft.area = args.area.filter(|a| !a.trim().is_empty());
        if let Some(name) = &args.assignee {
            draft.assignee = Some(self.assignee(name).await?);
        }
        for blocker in &args.blocked_by {
            draft.deps.push(Dependency { kind: DepKind::Blocks, on: task_id(blocker)? });
        }
        if let Some(from) = &args.discovered_from {
            draft.deps.push(Dependency { kind: DepKind::DiscoveredFrom, on: task_id(from)? });
        }
        draft.origin = Some(thread.clone());
        draft.untrusted = untrusted;
        let assignee = draft.assignee.clone();
        let op = TaskOp::Create { board: board.clone(), parent, draft };
        let task = self.ask_task(thread, op, None).await?;
        Ok(match assignee {
            _ if untrusted => format!(
                "Created task {task} of untrusted origin: it waits in the triage of board {board}'s lead, due to no \
                 one until the lead or a human accepts it."
            ),
            Some(to) => format!("Created task {task}, assigned to {to}."),
            None => format!("Created task {task}, unassigned: in the pool of board {board}'s team."),
        })
    }

    /// `task list` without a board: what the ant holds and what is due to it, then the boards.
    async fn held_and_due(&self, access: &TaskAccess) -> Result<String, String> {
        let due = access.stores.due(&self.ant).await.map_err(|e| format!("cannot read this ant's tasks: {e:#}"))?;
        let boards = access.stores.boards().await.map_err(|e| format!("cannot read the boards: {e:#}"))?;
        let mut text = if due.is_empty() {
            format!("{} holds no task, and none is due to it.", self.ant)
        } else {
            let mut text = format!("{} holds, or has due:", self.ant);
            for entry in &due {
                let _ = write!(text, "\n- {}", queued(entry));
            }
            text
        };
        if boards.is_empty() {
            text.push_str("\nNo board is on the bus; a human makes one with `ants board create`.");
        } else {
            text.push_str("\nBoards (`task list` with `board` lists one's tasks):");
            for board in &boards {
                let _ = write!(text, "\n- {}: {} (team {})", board.prefix, board.title, board.team);
            }
        }
        Ok(text)
    }

    /// `task_wait`.
    async fn task_wait(&self, thread: &ThreadId, args: TaskWait) -> Result<String, String> {
        let kind: WaitKind =
            named("wait", &args.kind, "task, pull_request, ci_run, command, person, input, time or review")?;
        let now = Utc::now();
        let lasting = self.task_access()?.deadlines.of(kind);
        let deadline = match (args.deadline.as_deref(), lasting) {
            (Some(deadline), _) => time(deadline, now)?,
            (None, Some(lasting)) => now + lasting,
            (None, None) => return Err("a wait on a time names it (`deadline`)".to_owned()),
        };
        let on = args.on.map(|on| on.trim().to_owned()).filter(|on| !on.is_empty());
        let pull_request = args.pull_request.map(|url| url.trim().to_owned()).filter(|url| !url.is_empty());
        if pull_request.is_some() && kind != WaitKind::Review {
            return Err(
                "`pull_request` names the pull request of a wait on review; a wait on a pull request names it \
                        by `on`"
                    .to_owned(),
            );
        }
        let wait = WaitSpec { kind, on, deadline };
        self.may_write_thread(thread).await?;
        let held = self.in_hand(thread, args.task.as_deref()).await?;
        self.may_declare(thread, &held).await?;
        if kind == WaitKind::Command && held.thread.as_ref() != Some(thread) {
            let there =
                held.thread.as_ref().map_or_else(|| "the attempt's thread".to_owned(), |id| format!("thread {id}"));
            return Err(format!(
                "a command wait can only watch background commands on {there}; run the command and set the wait \
                 there, or wait on time to check work running elsewhere"
            ));
        }
        self.record_branch(&held).await;
        let shown = waited(&wait);
        let before = held.wait.as_ref().filter(|_| held.reason == DueReason::Parked);
        let replaced = before.map_or_default(|w| format!(", in place of its wait on {}", waited(w)));
        if kind == WaitKind::PullRequest && args.result {
            let Some(url) = wait.on.as_deref() else {
                return Err("`result` names a pull request by its URL (`on`)".to_owned());
            };
            self.link_result(thread, &held, url).await?;
        }
        if let Some(url) = &pull_request {
            self.link_result(thread, &held, url).await?;
        }
        let change = TaskChange::WaitSet { wait: wait.clone() };
        let (task, revision) =
            self.ask_task_as(thread, TaskOp::Change { task: held.task.clone(), change }, held.fence, true).await?;
        let route = self.task_wait_route(&held, &wait, revision).await;
        let reviews = if kind == WaitKind::Review {
            let reviewed = match pull_request {
                Some(url) => format!(" They review the pull request {url}."),
                None => match read_task(self.task_access()?, &held.task).await.map(|h| waited_on(&h.task, None)) {
                    Ok(Some(url)) => format!(" They review the pull request {url}, the latest linked."),
                    Ok(None) => " No pull request is linked to the task, so they name only the head: once one is \
                                 open, wait on review again with its URL as `pull_request`."
                        .to_owned(),
                    Err(_) => String::new(),
                },
            };
            format!(
                " The keeper makes or asks again its reviews as the board's review policy names them, children of the \
                 task (`task show` of each), and the wait fires once each is closed, or one asks for changes or \
                 could not be made.{reviewed}"
            )
        } else {
            String::new()
        };
        Ok(format!(
            "Task {task} is parked, waiting on {shown}{replaced}; it holds no slot of this ant meanwhile.{reviews}{route}"
        ))
    }

    async fn task_wait_route(&self, held: &TaskDue, wait: &WaitSpec, revision: u64) -> String {
        let Some(thread) = held.thread.as_ref() else { return String::new() };
        let who = wait.on.as_deref().and_then(|on| on.parse::<UserId>().ok());
        let route = match (&wait.kind, who.as_ref()) {
            (WaitKind::Person, Some(who)) => {
                let reply = if self.humans.is_human(who) {
                    format!(", or run `ants reply {} TEXT`", held.task)
                } else {
                    String::new()
                };
                format!("Reply on task: {who} must reply to {} on thread {thread}{reply}.", self.ant)
            }
            (WaitKind::Input, Some(who)) => format!(
                "Reply on task: open thread {thread} for context. Supply input: {who} or a board lead can run \
                 `ants task supply-input {} --wait-revision {revision} TEXT` (or `/task supply-input` in chat, \
                 or `task` with `action: supply_input`, `task: {}` and `wait_revision: {revision}` in MCP). \
                 Messages do not satisfy this wait.",
                held.task, held.task
            ),
            _ => return String::new(),
        };
        let mut result = format!(" {route}");
        if let Some(human) = who.filter(|who| self.humans.is_human(who)) {
            let text = format!("[ants] Task {} waits on {}. {route}", held.task, waited(wait));
            let notice =
                Envelope::on_thread(thread.clone(), self.ant.clone(), human, text).as_notice(NoticeKind::TaskWaiting);
            if let Err(e) = (self.outbox)(notice).await {
                tracing::warn!(task = %held.task, %thread, error = %e, "sending a task wait notice");
                result.push_str(" The wait notice was not sent; send the route on the task thread.");
            }
        }
        result
    }

    /// Link the pull request at `url` to the task of `held` as its result, unless it is already.
    async fn link_result(&self, thread: &ThreadId, held: &TaskDue, url: &str) -> Result<(), String> {
        let history = read_task(self.task_access()?, &held.task).await?;
        if is_result(&history.task, url) {
            return Ok(());
        }
        if PullRef::parse(url).is_none() && !crate::tasks::keeper::forge_page(url) {
            return Err(format!(
                "{url} is no pull request of GitHub (https://github.com/OWNER/REPO/pull/N), Forgejo \
                 (https://HOST/OWNER/REPO/pulls/N) or the colony's forge (https://HOST/ACCOUNT/REPO#N), so it cannot be \
                 the task's result"
            ));
        }
        let change = TaskChange::Linked { link: link(url) };
        self.ask_task(thread, TaskOp::Change { task: held.task.clone(), change }, held.fence).await.map(drop)
    }

    /// `task_done`.
    async fn task_done(&self, thread: &ThreadId, args: TaskDone) -> Result<String, String> {
        let resolution = match args.resolution.as_deref() {
            Some(resolution) => named::<Resolution>("resolution", resolution, "done or failed")?,
            None => Resolution::Done,
        };
        let verdict = match args.verdict.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            Some(verdict) => Some(named::<ReviewVerdict>("verdict", verdict, "approve or changes")?),
            None => None,
        };
        self.may_write_thread(thread).await?;
        let held = self.in_hand(thread, args.task.as_deref()).await?;
        self.may_declare(thread, &held).await?;
        self.record_branch(&held).await;
        let change = TaskChange::Closed { resolution, reason: args.reason.clone(), verdict };
        let mut request =
            TaskRequest::new(&Requester::Ant(self.ant.clone()), TaskOp::Change { task: held.task.clone(), change });
        request.fence = held.fence;
        request.thread_id = Some(thread.clone());
        let outcome =
            self.task_access()?.ask(&request).await.map_err(|e| format!("the change was not asked: {e:#}"))?;
        if let Some(TaskOutcome::Refused { refusal: TaskRefusal::ResultUnlanded { url, .. } }) = &outcome {
            return self.wait_for_result(thread, &held, args.task, url, &args.reason).await;
        }
        let (task, _) = self.settled(&request, outcome, true)?;
        let verdict = match verdict {
            Some(ReviewVerdict::Approve) => ", approving the work",
            Some(ReviewVerdict::Changes) => ", asking for changes",
            None => "",
        };
        let mut text = format!("Task {task} is closed as {}{verdict}; its attempt has ended.", resolution.as_str());
        let closed = match self.tasks.get() {
            Some(access) => read_task(access, &task).await.inspect_err(|e| {
                tracing::warn!(%task, %thread, error = e, "reading a task closed as its attempt ended");
            }),
            None => Err(String::new()),
        };
        let Ok(closed) = closed else { return Ok(text) };
        if let (Some(trails), Some(fence)) = (self.trails.get(), held.fence) {
            trails.credit_task_runs(&closed, fence).await;
        }
        if resolution == Resolution::Done
            && let Some(suggestion) = self.unsaved_trail(thread, &closed.task).await
        {
            let _ = write!(text, "\n{suggestion}");
        }
        Ok(text)
    }

    /// `task_done` done on the task `held`, whose result pull request `url` has not landed, with `reason`: a wait on it
    /// as the result instead, the task closing as done once its commits land. The reason is kept as a note on the task.
    async fn wait_for_result(
        &self,
        thread: &ThreadId,
        held: &TaskDue,
        task: Option<String>,
        url: &str,
        reason: &str,
    ) -> Result<String, String> {
        let (id, fence) = (&held.task, held.fence);
        let wait = TaskWait {
            kind: "pull_request".to_owned(),
            on: Some(url.to_owned()),
            result: true,
            pull_request: None,
            deadline: None,
            task,
        };
        let parked = self.task_wait(thread, wait).await?;
        let note = format!("task_done done, waiting for {url} to land: {reason}");
        let note: String = note.chars().take(ants_proto::MAX_TASK_REASON).collect();
        let op = TaskOp::Change { task: id.clone(), change: TaskChange::Noted { note } };
        if let Err(e) = self.ask_task(thread, op, fence).await {
            tracing::debug!(task = %id, %thread, error = e, "noting the reason of a close turned into a wait");
        }
        Ok(format!(
            "Not closed: the result of the task, pull request {url}, has not landed, so `task_done` done turned into \
             a wait on it. {parked} The task closes as done once the pull request lands; if it is closed unlanded, \
             this ant is woken to link a new pull request (`task_wait` on it with `result`) or to close the task \
             as failed with the reason. A lead of the board or a human closes it as done at once, as an override."
        ))
    }

    /// The suggestion to save the script that was the trail of `task`, just closed as done ([`Hub::suggest_saving`]);
    /// none when its runs or the saved trails cannot be read, as the task is closed all the same.
    async fn unsaved_trail(&self, thread: &ThreadId, task: &Task) -> Option<String> {
        self.suggest_saving(thread, task).await.unwrap_or_else(|e| {
            tracing::warn!(task = %task.id, %thread, error = e, "finding whether the trail of a closed task is saved");
            None
        })
    }

    /// `task_release`: to `to`, else where [`Rights::release_target`] sends it, read from the task, its board and
    /// the team directory.
    async fn task_release(&self, thread: &ThreadId, args: TaskRelease) -> Result<String, String> {
        self.may_write_thread(thread).await?;
        let held = self.in_hand(thread, args.task.as_deref()).await?;
        self.may_declare(thread, &held).await?;
        let to = match args.to.as_deref() {
            Some(name) => Some(self.assignee(name).await?),
            None => self.release_target(&held.task).await,
        };
        self.record_branch(&held).await;
        let change = TaskChange::Released { reason: args.reason, to: to.clone() };
        let task = self.ask_task(thread, TaskOp::Change { task: held.task, change }, held.fence).await?;
        Ok(match to {
            Some(to) => format!("Task {task} is released to {to}; its attempt has ended."),
            None => format!("Task {task} is released to none, back to its board's pool; its attempt has ended."),
        })
    }

    /// Where the ant releases `task` by default ([`Rights::release_target`]); none when the task, its board or the
    /// directory cannot be read, the keeper then refusing a release it does not allow.
    async fn release_target(&self, id: &TaskId) -> Option<Assignee> {
        let stores = &self.task_access().ok()?.stores;
        let task = stores.task(id).await.ok()??.task;
        let board = stores.board(&id.board()).await.ok()??;
        let directory = crate::teams::read_quickly(&stores.teams).await.unwrap_or_default();
        Rights { board: &board, directory: &directory }.release_target(&task, &self.ant)
    }
}

/// Task `id` with its history, or why it cannot be read.
async fn read_task(access: &TaskAccess, id: &TaskId) -> Result<TaskHistory, String> {
    match access.stores.task(id).await {
        Ok(Some(history)) => Ok(history),
        Ok(None) => Err(format!("there is no task {id}: `task list` with its board lists them")),
        Err(e) => Err(format!("cannot read task {id}: {e:#}")),
    }
}

/// `task list` of `board`: its open tasks, all with `all`, in id order.
async fn list_board(access: &TaskAccess, board: &BoardPrefix, all: bool) -> Result<String, String> {
    let read = access.stores.board_tasks(board).await.map_err(|e| format!("cannot read board {board}: {e:#}"))?;
    if read.tasks.is_empty() && access.stores.board(board).await.ok().flatten().is_none() {
        return Err(format!("there is no board {board}: `task list` without a board lists them"));
    }
    let set = TaskSet::new(read.tasks.iter().map(|s| s.task.clone()));
    let now = Utc::now();
    let mut shown: Vec<&Task> = set.tasks().filter(|t| all || !t.state.is_closed()).collect();
    shown.sort_by(|a, b| a.id.cmp(&b.id));
    if shown.is_empty() {
        return Ok(format!("Board {board} has no {}task.", if all { "" } else { "open " }));
    }
    let mut text = format!("Board {board}, {} {}tasks:", shown.len(), if all { "" } else { "open " });
    for task in shown.iter().take(MAX_LISTED) {
        let status = match task.state {
            ants_proto::TaskState::Open if set.is_ready(task, now) => "ready",
            ants_proto::TaskState::Open => "blocked",
            state => state.as_str(),
        };
        let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
        let _ = write!(text, "\n- {} [{status}] P{} {assignee}: {}", task.id, task.priority, task.title);
    }
    if shown.len() > MAX_LISTED {
        let _ = write!(text, "\n- and {} more", shown.len() - MAX_LISTED);
    }
    for unreadable in &read.unreadable {
        let _ = write!(text, "\n- unreadable: {unreadable}");
    }
    Ok(text)
}

/// `task why`: every reason task `id` is not ready, its blockers read on whichever board they are.
async fn why(access: &TaskAccess, id: &TaskId) -> Result<String, String> {
    let history = read_task(access, id).await?;
    let board = access.stores.board_tasks(&id.board()).await.map_err(|e| format!("cannot read its board: {e:#}"))?;
    let mut set = TaskSet::new(board.tasks.into_iter().map(|s| s.task));
    for blocker in history.task.blockers().filter(|b| b.board() != id.board()) {
        if let Ok(Some(other)) = access.stores.task(blocker).await {
            set.insert(other.task);
        }
    }
    let reasons: Vec<NotReady> = set.why(&history.task, Utc::now());
    if reasons.is_empty() {
        return Ok(format!("Task {id} is ready."));
    }
    let mut lines: Vec<String> = reasons.iter().map(|r| format!("- {r}")).collect();
    lines.extend(ants_client::tasks::trail_gate(&history.task).map(|why| format!("- {why}")));
    Ok(format!("Task {id} is not ready:\n{}", lines.join("\n")))
}

/// The tasks of every board whose dependency names `id`: what it blocks, and what is related to it.
async fn dependents(access: &TaskAccess, id: &TaskId) -> Result<Dependents, String> {
    let boards = access.stores.boards().await.map_err(|e| format!("cannot read the boards: {e:#}"))?;
    let mut set = TaskSet::default();
    for board in boards {
        let read = access
            .stores
            .board_tasks(&board.prefix)
            .await
            .map_err(|e| format!("cannot read board {}: {e:#}", board.prefix))?;
        for stored in read.tasks {
            set.insert(stored.task);
        }
    }
    let of = |kind| set.dependents(id, kind).into_iter().map(|t| format!("{} ({})", t.id, t.state.as_str())).collect();
    Ok(Dependents { blocks: of(DepKind::Blocks), related: of(DepKind::Related) })
}

/// What depends on a task, as `task show` lists it.
struct Dependents {
    blocks: Vec<String>,
    related: Vec<String>,
}

/// The questions this ant asked on the threads of `task` that no answer was read to, or why they could not be read.
async fn open_questions(access: &TaskAccess, task: &Task) -> Result<Vec<ants_client::questions::Open>, String> {
    let Some(QuestionReads { js, ant, reading, humans, behalf }) = &access.questions else { return Ok(Vec::new()) };
    let since = std::time::SystemTime::now() - QUESTIONS_SINCE;
    let open = crate::stream::questions::open_asked(js, ant, *reading, since, humans, behalf)
        .await
        .map_err(|e| format!("{e:#}"))?;
    Ok(ants_client::questions::on_task(&open, task).into_iter().cloned().collect())
}

/// The lines of `asked`, the questions to humans open on a task's threads, or why they could not be read.
fn asked_lines(text: &mut String, asked: &Result<Vec<ants_client::questions::Open>, String>) {
    match asked {
        Ok(open) => {
            for question in open {
                let _ = writeln!(
                    text,
                    "open question: message {} to {} on thread {}, no answer read yet: {}",
                    question.id,
                    question.to,
                    question.thread,
                    question.gist()
                );
            }
        }
        Err(e) => {
            let _ = writeln!(text, "open questions: not read ({e})");
        }
    }
}

fn dependent_lines(text: &mut String, dependents: &Result<Dependents, String>) {
    match dependents {
        Ok(dependents) => {
            if !dependents.blocks.is_empty() {
                let _ = writeln!(text, "blocks: {}", dependents.blocks.join(", "));
            }
            if !dependents.related.is_empty() {
                let _ = writeln!(text, "related by: {}", dependents.related.join(", "));
            }
        }
        Err(e) => {
            let _ = writeln!(text, "dependents: not read ({e})");
        }
    }
}

/// Neither a scan of every board nor a month of messages should hold up an already loaded task.
async fn show_with_details(
    history: &TaskHistory,
    dependencies: impl Future<Output = Result<Dependents, String>>,
    questions: impl Future<Output = Result<Vec<ants_client::questions::Open>, String>>,
    budget: std::time::Duration,
) -> String {
    let deadline = tokio::time::Instant::now() + budget;
    let (deps, asked) =
        tokio::join!(tokio::time::timeout_at(deadline, dependencies), tokio::time::timeout_at(deadline, questions));
    let deps = deps.unwrap_or_else(|_| Err("timed out".into()));
    let asked = asked.unwrap_or_else(|_| Err("timed out".into()));
    show(history, &deps, &asked)
}

/// A task with its latest events, as `task show` shows it, what depends on it (`dependents`) and the questions to
/// humans open on its threads (`asked`).
fn show(
    history: &TaskHistory,
    dependents: &Result<Dependents, String>,
    asked: &Result<Vec<ants_client::questions::Open>, String>,
) -> String {
    let task = &history.task;
    let mut text = format!("Task {}: {}\n", task.id, task.title);
    if task.untrusted {
        let triage = if task.in_triage() { " It waits in the board lead's triage." } else { "" };
        let _ = writeln!(text, "{UNTRUSTED_TEXT}{triage}");
    }
    let assignee = task.assignee.as_ref().map_or_else(|| "none".to_owned(), ToString::to_string);
    let _ = writeln!(
        text,
        "{} {}, priority {}, assigned to {assignee}, created by {}",
        task.state.as_str(),
        task.kind.as_str(),
        task.priority,
        task.created_by
    );
    if let Some(area) = &task.area {
        let _ = writeln!(text, "area: {area}");
    }
    if task.no_trail {
        let _ = writeln!(text, "no_trail: new attempts are exempt from using a trail");
    }
    if let Some(review) = &task.review {
        let head = review.head.as_deref().map_or_else(String::new, |h| format!(" at the head {h}"));
        let pull = review.pull_request.as_deref().map_or_else(String::new, |url| format!(" in the pull request {url}"));
        let _ = writeln!(
            text,
            "reviews the {} of {}{head}{pull}",
            review.aspect,
            task.id.parent().map_or_default(|p| p.to_string())
        );
    }
    if let Some(verdict) = task.verdict {
        let _ = writeln!(text, "verdict: {}", verdict.as_str());
    }
    if let Some(reason) = &task.reason {
        let _ = writeln!(text, "reason: {reason}");
    }
    if let Some(until) = task.defer_until {
        let _ = writeln!(text, "deferred until {}", until.to_rfc3339());
    }
    for dep in &task.deps {
        let _ = writeln!(text, "{}: {}", dep.kind.shown(), dep.on);
    }
    dependent_lines(&mut text, dependents);
    for link in &task.links {
        if let Link::Reference { label, url } = link {
            let _ = writeln!(text, "reference: {label}: {url}");
        } else {
            let _ = writeln!(text, "link: {}", serde_json::to_string(link).unwrap_or_default());
        }
    }
    if let Some(attempt) = &task.attempt {
        let ended = attempt.ended.as_ref().map_or_else(|| "live".to_owned(), |e| format!("ended {}", e.end.as_str()));
        let place = task.thread_channel(&attempt.thread).map_or_default(|c| format!(" in channel {c}"));
        let _ = writeln!(
            text,
            "attempt {} of {}: {} on thread {}{place}, {ended}",
            task.attempts, attempt.ant, attempt.machine, attempt.thread
        );
        if let Some(branch) = &attempt.branch {
            let unpushed = if branch.unpushed { ", with commits not pushed" } else { "" };
            let _ = writeln!(text, "branch: {}{unpushed}", branch.name);
        }
        let _ = writeln!(text, "{}", ants_client::tasks::trail_text(attempt));
    }
    if let Some(why) = ants_client::tasks::trail_gate(task) {
        let _ = writeln!(text, "{why}");
    }
    for thread in &task.threads {
        let place =
            thread.channel.as_ref().map_or_else(|| " (the ant's own)".to_owned(), |c| format!(" in channel {c}"));
        let _ = writeln!(text, "thread {} for {}{place}", thread.thread, thread.assignee);
    }
    asked_lines(&mut text, asked);
    if let Some(wait) = &task.wait {
        let spec = WaitSpec { kind: wait.kind, on: wait.on.clone(), deadline: wait.deadline };
        let state =
            wait.fired.as_ref().map_or_else(|| "armed".to_owned(), |f| format!("{:?}", f.outcome).to_lowercase());
        let _ = writeln!(text, "wait: {} ({state})", waited(&spec));
        if let Some(revision) = wait.revision.filter(|_| wait.is_armed()) {
            let _ = writeln!(text, "input wait revision: {revision}");
        }
    }
    if !task.body.is_empty() {
        let _ = writeln!(text, "\n{}", task.body);
    }
    if !task.acceptance.is_empty() {
        let _ = writeln!(text, "\nAcceptance: {}", task.acceptance);
    }
    let skipped = history.events.len().saturating_sub(MAX_EVENTS);
    text.push_str(if skipped > 0 { "\nLatest events:" } else { "\nEvents:" });
    for (_, event) in &history.events[skipped..] {
        let _ = write!(text, "\n- {}", event_line(event));
    }
    text
}

/// One event of a task's log, as `task show` lists it.
fn event_line(event: &TaskEvent) -> String {
    let at = event.at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let detail = match &event.change {
        TaskChange::Assigned { to: Some(to) } => format!(" to {to}"),
        TaskChange::Assigned { to: None } | TaskChange::Released { to: None, .. } => " to none".to_owned(),
        TaskChange::AttemptStarted { thread, channel: None, .. } => format!(" on thread {thread}"),
        TaskChange::AttemptStarted { thread, channel: Some(channel), .. } => {
            format!(" on thread {thread} in channel {channel}")
        }
        TaskChange::WaitSet { wait } => format!(": {}", waited(wait)),
        TaskChange::InputSupplied { input, .. } => format!(": {input:?}"),
        TaskChange::Linked { link: Link::Reference { label, url } } => format!(" reference: {label}: {url}"),
        TaskChange::ReferenceRemoved { url } => format!(": {url}"),
        TaskChange::Noted { note } => format!(": {note}"),
        TaskChange::Closed { resolution, reason, verdict } => {
            let verdict = verdict.map_or_default(|v| format!(" ({})", v.as_str()));
            format!(" {}{verdict}: {reason}", resolution.as_str())
        }
        TaskChange::AttemptTrailRun { run } => format!(" {run}"),
        TaskChange::AttemptNoTrail { reason } => format!(": {reason}"),
        TaskChange::Released { reason, to: Some(to) } => format!(" to {to}: {reason}"),
        TaskChange::Stalled { reason } => format!(": {reason}"),
        _ => String::new(),
    };
    format!("{at} {} {}{detail}", event.by, event.change.name())
}

/// An entry of the ant's queue, as `task list` lists it.
fn queued(entry: &TaskDue) -> String {
    let on = entry.thread.as_ref().map_or_default(|t| format!(" on thread {t}"));
    let state = match entry.reason {
        DueReason::Ready => "ready".to_owned(),
        DueReason::Pool => "ready in a pool".to_owned(),
        DueReason::Running => format!("being built{on}"),
        DueReason::Parked => {
            let wait = entry.wait.as_ref().map_or_else(|| "something".to_owned(), waited);
            format!("parked{on}, waiting on {wait}")
        }
        DueReason::WaitFired => format!("its wait is over{on}"),
    };
    format!("{} (priority {}): {state}", entry.task, entry.priority)
}

/// What a wait waits on, and until when.
fn waited(wait: &WaitSpec) -> String {
    let until = wait.deadline.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    match &wait.on {
        Some(on) if wait.kind == WaitKind::Review => format!("its reviews of the head {on} until {until}"),
        Some(on) if wait.kind == WaitKind::Input => format!("input from {on} or a board lead until {until}"),
        Some(on) => format!("{} {on} until {until}", wait.kind.as_str().replace('_', " ")),
        None if wait.kind == WaitKind::PullRequest => format!("its own pull request until {until}"),
        None if wait.kind == WaitKind::Review => format!("its reviews until {until}"),
        None => format!("the time {until}"),
    }
}

/// `refusal`, the keeper's answer to a change asked under an attempt when `declared`, as a sentence saying what to do.
fn refused(refusal: &TaskRefusal, declared: bool) -> String {
    match refusal {
        TaskRefusal::Stale { task, .. } | TaskRefusal::NoLiveAttempt { task } if declared => format!(
            "the attempt at task {task} this call acted under has ended meanwhile (lost, or the task closed, \
             released or stalled elsewhere), so nothing was declared, and there is nothing to retry: `task show \
             {task}` shows where the task stands"
        ),
        TaskRefusal::NoSuchTask { .. } => format!("{refusal}: `task list` with its board lists the tasks"),
        TaskRefusal::NoSuchBoard { .. } => format!("{refusal}: `task list` without a board lists the boards"),
        TaskRefusal::TaskExists { task } => format!("{refusal}: `task show {task}` shows it"),
        TaskRefusal::NotAllowed { .. } => format!(
            "{refusal}: a human, or the lead of the board's team or of a team above it, makes that change; ask the \
             lead with send_message or ask_ant"
        ),
        TaskRefusal::WrongState { task, .. } => format!("{refusal}; `task show {task}` shows where it stands"),
        TaskRefusal::Cycle { .. } => format!(
            "{refusal}: leave out the closing dependency or replace the circular wait with a timed wait and ask the lead to resolve the order. Keep required reviews"
        ),
        TaskRefusal::LiveAttempt { task, .. } => format!("{refusal}: `task show {task}` shows whose"),
        TaskRefusal::NoLiveAttempt { task } | TaskRefusal::Stale { task, .. } => {
            format!("{refusal}: `task show {task}` shows where it stands")
        }
        TaskRefusal::NotReady { task, .. } => format!("{refusal}: `task why {task}` lists what holds it"),
        TaskRefusal::NoLog => format!("{refusal}; until a human does, the board cannot be used"),
        TaskRefusal::Unreadable { .. } => format!("{refusal}: a human repairs it; tell the thread's owner"),
        TaskRefusal::Busy { .. } => refusal.to_string(),
        TaskRefusal::Expired => "the request expired before the keeper took it: the clocks of this machine and of the \
                                 one running `ants signer` disagree; tell the thread's owner"
            .to_owned(),
        TaskRefusal::Invalid { .. } => format!("{refusal}; correct it and call again"),
        TaskRefusal::TrailNeeded { .. } | TaskRefusal::ResultUnlanded { .. } => refusal.to_string(),
        TaskRefusal::BoardPaused { board, .. } => {
            format!("{refusal}: a human resumes it with `ants board resume {board}`; tell the thread's owner")
        }
    }
}

/// What a change of `task` (none for a creation) left unanswered within [`TASKADM_WAIT`] tells.
fn silent(task: Option<&TaskId>) -> String {
    let check = task.map_or_else(
        || "`task list` with the board tells whether it was".to_owned(),
        |task| format!("`task show {task}` tells whether it was"),
    );
    format!(
        "no keeper answered within {}s (the keeper runs in `ants signer`), so the change may not have been made: \
         {check}; while none answers, tell the thread's owner",
        TASKADM_WAIT.as_secs()
    )
}

#[tool_router(router = tasks_router, vis = "pub(super)")]
impl Tools {
    #[tool(description = "The task board: tasks of a project's board, assigned to ants, teams or humans and started \
        by the daemons. `action` is `list` (without `board`, what this ant holds and what is due to it, and the \
        boards; with `board`, its open tasks, `all` for the closed too), `show` (a task, its references, attempt, wait \
        and latest events), `why` (every reason a task is not ready), `create` (on `board`, or as a child of \
        `parent`: `title`, `body`, `acceptance`, `kind`, `priority`, `area`, `assignee`, `blocked_by`, \
        `discovered_from`), `assign` (`assignee`, or none back to the board's pool), `note` (a `note` kept in the \
        task's log), `add_reference` (`label` and HTTPS `url`) or `remove_reference` (the exact `url`), \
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
        Ok(text(self.hub.task(&thread, args).await))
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
    //! Task detail availability and refusal messages.
    use super::*;

    #[tokio::test]
    async fn show_keeps_task_when_optional_reads_stall() {
        use std::future::{pending, ready};
        use std::time::Duration;
        let mut draft = TaskDraft::new("Ship it", 2);
        draft.body = "Read the report".into();
        draft.acceptance = "Verified".into();
        let task = draft.task(id(), &"dev-b".parse().unwrap(), Utc::now()).unwrap();
        let history = TaskHistory { task, last: 1, events: vec![] };
        let budget = Duration::ZERO;
        tokio::time::timeout(Duration::from_secs(1), async {
            let text = show_with_details(&history, pending(), pending(), budget).await;
            for line in [
                "Read the report",
                "Acceptance: Verified",
                "dependents: not read (timed out)",
                "open questions: not read (timed out)",
            ] {
                assert!(text.contains(line), "{text}");
            }
            let deps = Dependents { blocks: vec!["sq-b2 (active)".into()], related: vec![] };
            let text = show_with_details(&history, ready(Ok(deps)), pending(), budget).await;
            assert!(text.contains("blocks: sq-b2 (active)"), "{text}");
        })
        .await
        .unwrap();
    }

    fn id() -> TaskId {
        "sq-a1".parse().unwrap()
    }

    #[test]
    fn a_stale_declaration_reads_as_an_ended_attempt_not_an_error_to_retry() {
        let stale = TaskRefusal::Stale { task: id(), fence: 7, live: None };
        let said = refused(&stale, true);
        assert!(said.starts_with("the attempt at task sq-a1 this call acted under has ended meanwhile"), "{said}");
        assert!(said.contains("nothing to retry") && !said.contains("try again"), "{said}");
        assert_eq!(refused(&TaskRefusal::NoLiveAttempt { task: id() }, true), said);
    }

    #[test]
    fn every_refusal_and_a_silent_keeper_say_what_to_do() {
        let refusals = [
            TaskRefusal::NoSuchTask { task: id() },
            TaskRefusal::NoSuchBoard { board: "sq".parse().unwrap() },
            TaskRefusal::TaskExists { task: id() },
            TaskRefusal::NotAllowed { by: "dev-a".parse().unwrap(), what: "assign sq-a1".to_owned() },
            TaskRefusal::WrongState { task: id(), state: ants_proto::TaskState::Done, why: "closed".to_owned() },
            TaskRefusal::Cycle { path: vec![id(), id()] },
            TaskRefusal::LiveAttempt { task: id(), fence: 3 },
            TaskRefusal::NoLiveAttempt { task: id() },
            TaskRefusal::Stale { task: id(), fence: 3, live: Some(9) },
            TaskRefusal::NotReady { task: id(), reasons: Vec::new() },
            TaskRefusal::NoLog,
            TaskRefusal::Unreadable { key: "sq.a1".to_owned(), why: "bad".to_owned() },
            TaskRefusal::Busy { task: id() },
            TaskRefusal::Expired,
            TaskRefusal::Invalid { why: "no title".to_owned() },
            TaskRefusal::BoardPaused { board: "sq".parse().unwrap(), by: "quang".parse().unwrap(), since: Utc::now() },
        ];
        for refusal in &refusals {
            let said = refused(refusal, false);
            let tells = ["`task", "lead", "human", "correct it", "try again", "owner", "leave out"];
            assert!(tells.iter().any(|t| said.contains(t)), "{refusal:?} tells nothing to do: {said}");
        }
        let said = silent(Some(&id()));
        assert!(said.starts_with("no keeper answered within 10s") && said.contains("`task show sq-a1`"), "{said}");
    }

    #[test]
    fn times_are_durations_from_now_or_rfc3339() {
        let now = Utc::now();
        assert_eq!(time("2h", now).unwrap(), now + chrono::TimeDelta::hours(2));
        assert_eq!(time("2026-12-02T09:00:00Z", now).unwrap().to_rfc3339(), "2026-12-02T09:00:00+00:00");
        assert!(time("soon", now).unwrap_err().contains("RFC 3339"));
    }
}
