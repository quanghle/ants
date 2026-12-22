//! The actions of the `task` tool: the reads of the boards and the changes asked of the keeper outside a declaration.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use ants_client::tasks::Resume;
use ants_proto::{
    BoardPrefix, CloseDuplicate, ColonyEntry, DepKind, Dependency, DispatchRank, DueReason, Link, MilestoneId,
    MilestoneOp, Requester, Resolution, ResultAction, TaskChange, TaskDraft, TaskId, TaskKind, TaskOp, TaskOutcome,
    TaskReadOp, TaskReadOutcome, TaskRefusal, TaskRequest, ThreadId,
};
use chrono::Utc;
use futures::FutureExt as _;

use super::show::{
    details, held_resumes, list_board, open_questions, queued, read_task, refused, show_with_details, why,
};
use super::{TaskAccess, TaskArgs, named, task_id};
use crate::mcp::Hub;

/// How long `task show` and `task why` wait on what they read beyond the task itself.
const TASK_READ_BUDGET: std::time::Duration = std::time::Duration::from_secs(3);

/// The line `task why` adds of the keeper's answer: the task's focus hold, else where it ranks among what is due on its
/// board, else none; a warning when the keeper was not read.
fn keeper_why(read: Result<anyhow::Result<Option<TaskReadOutcome>>, tokio::time::error::Elapsed>) -> Option<String> {
    let snapshot = match read {
        Ok(Ok(Some(TaskReadOutcome::TaskWhy(snapshot)))) => snapshot,
        Ok(Ok(Some(TaskReadOutcome::Denied(denial)))) => return Some(format!("focus hold: not read ({denial})")),
        Ok(Ok(Some(_))) => return Some("focus hold: not read (the keeper answered another read)".to_owned()),
        Ok(Ok(None)) | Err(_) => return Some("focus hold: not read (no keeper answered in time)".to_owned()),
        Ok(Err(e)) => return Some(format!("focus hold: not read ({e:#})")),
    };
    match (&snapshot.focus_hold, snapshot.dispatch_rank) {
        (Some(hold), _) => Some(format!("held: {hold}")),
        (None, Some(rank)) => Some(format!("due: {}", rank_text(rank))),
        (None, None) => None,
    }
}

/// Where a task ranks among what is due on its board, in words, as `ants task why` says it.
fn rank_text(rank: DispatchRank) -> &'static str {
    match rank {
        DispatchRank::P0 => "priority 0 first",
        DispatchRank::BlockerOrPrereq => "a blocker of the focus, or its prerequisite",
        DispatchRank::FocusedScope => "in the focus's scope",
        DispatchRank::Unfocused => "the board focuses on none",
        DispatchRank::Spillover => "spillover from another milestone",
        DispatchRank::Backlog => "backlog, in no milestone",
    }
}

impl Hub {
    /// What `task` does: `action` read or changed.
    pub(super) async fn task(&self, thread: &ThreadId, args: TaskArgs) -> Result<String, String> {
        let access = self.task_access()?;
        let action = args.action.trim().to_owned();
        let needed = || args.task.as_deref().ok_or(format!("{action} names the task (`task`)")).and_then(task_id);
        match action.as_str() {
            "list" => match args.board.as_deref() {
                None => self.held_and_due(access).await,
                Some(board) => {
                    let board: BoardPrefix = board.trim().parse().map_err(|e| format!("{e}"))?;
                    list_board(access, &board, args.all, self.resume_colony()).await
                }
            },
            "show" => {
                let id = needed()?;
                let history = read_task(access, &id).await?;
                let colony = self.read_colony().shared();
                let resume = colony.clone().map(Option::unwrap_or_default);
                Ok(show_with_details(
                    &history,
                    |deadline| Box::pin(details(access, &id, &self.ant, colony, deadline)),
                    Box::pin(open_questions(access, &history.task)),
                    resume,
                    TASK_READ_BUDGET,
                )
                .await)
            }
            "why" => Box::pin(self.task_why(access, needed()?)).await,
            "close" => self.task_close(thread, args).await,
            "handoff" | "hold" | "resume" | "abandon" => {
                let id = needed()?;
                self.result_responsibility(thread, access, id, &action, args).await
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
                let recoverable = args.recoverable;
                let change = TaskChange::Assigned { to: to.clone(), recoverable };
                let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
                Ok(match to {
                    Some(to) if recoverable => format!(
                        "Task {task} is assigned to {to}, recoverable: unstarted past its clock while {to} is held, \
                         it goes back to its board's pool once."
                    ),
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
                // A removal takes a reference, or else an unmerged pull request link: "link" names either.
                let (change, done) = if action == "add_reference" {
                    let label = args.label.ok_or("add_reference takes `label`")?;
                    (TaskChange::Linked { link: Link::Reference { label, url } }, "Reference added to")
                } else {
                    (TaskChange::ReferenceRemoved { url }, "Link removed from")
                };
                let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
                Ok(format!("{done} task {task}."))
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
                 add_dependency, remove_dependency, supply_input, why, close, handoff, hold, resume, abandon or no_trail"
            )),
        }
    }

    async fn result_responsibility(
        &self,
        thread: &ThreadId,
        access: &TaskAccess,
        id: TaskId,
        action: &str,
        args: TaskArgs,
    ) -> Result<String, String> {
        self.may_write(thread).await?;
        let action = match action {
            "handoff" => ResultAction::Handoff {
                task: task_id(args.on.as_deref().ok_or("handoff takes the successor task (`on`)")?)?,
            },
            "hold" => ResultAction::Hold {
                reason: args.reason.filter(|r| !r.trim().is_empty()).ok_or("hold takes `reason`")?,
                until: super::time(args.deadline.as_deref().ok_or("hold takes `deadline`")?, Utc::now())?,
            },
            "resume" => ResultAction::Resume,
            "abandon" => ResultAction::Abandon {
                reason: args.reason.filter(|r| !r.trim().is_empty()).ok_or("abandon takes `reason`")?,
            },
            _ => unreachable!(),
        };
        let url = match args.url {
            Some(url) => url,
            None => read_task(access, &id)
                .await?
                .task
                .unlanded_result()
                .map(str::to_owned)
                .ok_or_else(|| format!("task {id} has no unlanded result; name one with `url`"))?,
        };
        let task = self
            .ask_task(
                thread,
                TaskOp::Change { task: id, change: TaskChange::ResultResponsibility { url, action } },
                None,
            )
            .await?;
        Ok(format!("Result responsibility recorded on task {task}."))
    }

    /// `task why`: every reason `id` is not ready, then the focus hold the keeper reads for it.
    async fn task_why(&self, access: &TaskAccess, id: TaskId) -> Result<String, String> {
        let request = crate::tasks::keeper::read_of(&self.ant, TaskReadOp::TaskWhy { task: id.clone() });
        let keeper = tokio::time::timeout(TASK_READ_BUDGET, access.keeping.read(&request));
        let (text, keeper) = tokio::join!(why(access, &id, &self.ant, self.read_colony(), TASK_READ_BUDGET), keeper);
        let mut text = text?;
        if let Some(line) = keeper_why(keeper) {
            let _ = write!(text, "\n{line}");
        }
        Ok(text)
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

    /// `task close`: `args.task` closed as done, a duplicate of `args.duplicate_of`, leaving its milestone under the
    /// digest of an approved removal preview when the original takes no place there.
    async fn task_close(&self, thread: &ThreadId, args: TaskArgs) -> Result<String, String> {
        let id = args.task.as_deref().ok_or_else(|| "close names the task (`task`)".to_owned()).and_then(task_id)?;
        let original = args
            .duplicate_of
            .as_deref()
            .ok_or_else(|| {
                "close closes a task as a duplicate of another (`duplicate_of`); the task in hand closes with \
                 task_done"
                    .to_owned()
            })
            .and_then(task_id)?;
        let reason = args.reason.filter(|r| !r.trim().is_empty()).ok_or("close takes the reason (`reason`)")?;
        if args.request_exclusion && args.removal_preview_digest.is_none() {
            return Err("request_exclusion goes with removal_preview_digest, the digest of the approved preview of \
                        the task leaving its milestone"
                .to_owned());
        }
        self.may_write(thread).await?;
        let duplicate = CloseDuplicate {
            duplicate_of: Some(original.clone()),
            removal_preview_digest: args.removal_preview_digest,
            request_exclusion: args.request_exclusion,
            ..CloseDuplicate::default()
        };
        let change = TaskChange::Closed { resolution: Resolution::Done, reason, verdict: None, duplicate };
        let task = self.ask_task(thread, TaskOp::Change { task: id, change }, None).await?;
        Ok(format!("Task {task} is closed as a duplicate of {original}."))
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
            && (args.assignee.is_some() || args.parent.is_some() || args.milestone.is_some())
        {
            return Err(format!(
                "{why}, so a task created from it goes to the board lead's triage: leave out `assignee`, `parent` \
                 and `milestone`, the lead assigns and scopes it from there"
            ));
        }
        let milestone = args.milestone.as_deref().map(|m| m.trim().parse::<MilestoneId>()).transpose();
        let milestone = milestone.map_err(|e| format!("{e}"))?;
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
        draft.recoverable = args.recoverable;
        draft.origin = Some(thread.clone());
        draft.untrusted = untrusted;
        let assignee = draft.assignee.clone();
        let recoverable = draft.recoverable;
        let op = TaskOp::Create { board: board.clone(), parent, draft };
        let task = self.ask_task(thread, op, None).await?;
        let scoped = match milestone {
            Some(milestone) => format!(" {}", self.scope_created(thread, milestone, &task).await),
            None => String::new(),
        };
        let created = match assignee {
            _ if untrusted => format!(
                "Created task {task} of untrusted origin: it waits in the triage of board {board}'s lead, due to no \
                 one until the lead or a human accepts it."
            ),
            Some(to) if recoverable => format!("Created task {task}, assigned to {to}, recoverable."),
            Some(to) => format!("Created task {task}, assigned to {to}."),
            None => format!("Created task {task}, unassigned: in the pool of board {board}'s team."),
        };
        Ok(created + &scoped)
    }

    /// Add task `task`, just created, to the scope of `milestone`, as `milestone scope_add` does: the sentence saying
    /// so, or why not, the task staying created either way.
    async fn scope_created(&self, thread: &ThreadId, milestone: MilestoneId, task: &TaskId) -> String {
        let op = MilestoneOp::ScopeAdd {
            milestone: milestone.clone(),
            tasks: vec![task.clone()],
            blocker: false,
            reason: None,
        };
        let mut request = TaskRequest::new(&Requester::Ant(self.ant.clone()), TaskOp::Milestone(op));
        request.thread_id = Some(thread.clone());
        let outcome = match self.task_access() {
            Ok(access) => access.ask(&request).await.map_err(|e| format!("the change was not asked: {e:#}")),
            Err(e) => Err(e),
        };
        match outcome {
            Ok(Some(TaskOutcome::MilestoneApplied { last, .. })) => {
                format!("It is in the scope of milestone {milestone} (record {last}).")
            }
            Ok(Some(TaskOutcome::Refused { refusal })) => {
                format!("It is not in the scope of milestone {milestone}: {}", refused(&refusal, false))
            }
            Ok(Some(_)) => format!("It is not in the scope of milestone {milestone}: the keeper answered otherwise."),
            Ok(None) => format!(
                "Whether it is in the scope of milestone {milestone} is not known: no keeper answered; \
                 milestone(action: \"show\") tells"
            ),
            Err(e) => format!("It is not in the scope of milestone {milestone}: {e}"),
        }
    }

    /// `task list` without a board: what the ant holds and what is due to it, then the boards.
    async fn held_and_due(&self, access: &TaskAccess) -> Result<String, String> {
        let due = access.stores.due(&self.ant).await.map_err(|e| format!("cannot read this ant's tasks: {e:#}"))?;
        let boards = access.stores.boards().await.map_err(|e| format!("cannot read the boards: {e:#}"))?;
        let mut text = if due.is_empty() {
            format!("{} holds no task, and none is due to it.", self.ant)
        } else {
            let mut text = format!("{} holds, or has due:", self.ant);
            let now = Utc::now();
            let fired = due.iter().any(|entry| entry.reason == DueReason::WaitFired);
            let resumes: BTreeMap<_, _> = if fired {
                let (colony, tasks) = tokio::join!(self.resume_colony(), held_resumes(access, &due));
                tasks
                    .into_iter()
                    .map(|task| {
                        let state = Resume::of(&task, &colony, now)
                            .map_or_else(|| task.state.as_str().to_owned(), |resume| resume.label(now));
                        (task.id, state)
                    })
                    .collect()
            } else {
                BTreeMap::new()
            };
            for entry in &due {
                let _ = write!(text, "\n- {}", queued(entry, resumes.get(&entry.task).map(String::as_str)));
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
    async fn resume_colony(&self) -> Vec<ColonyEntry> {
        self.read_colony().await.unwrap_or_default()
    }

    /// The colony's entries, None when they could not be read within [`TASK_READ_BUDGET`].
    fn read_colony(&self) -> futures::future::BoxFuture<'static, Option<Vec<ColonyEntry>>> {
        let read = (self.colony)();
        Box::pin(async move { tokio::time::timeout(TASK_READ_BUDGET, read).await.ok().and_then(Result::ok) })
    }
}
