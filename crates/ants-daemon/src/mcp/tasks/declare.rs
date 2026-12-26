//! The declarations `task_wait`, `task_done` and `task_release`: where the task in hand stands as a turn holding it
//! ends (requirement ants-r0ilb.11).

use std::fmt::Write as _;

use ants_proto::{
    Assignee, DueReason, Envelope, NoticeKind, Requester, Resolution, ReviewVerdict, Rights, Task, TaskChange, TaskDue,
    TaskId, TaskOp, TaskOutcome, TaskRefusal, TaskRequest, ThreadId, UserId, WaitKind, WaitSpec,
};
use chrono::Utc;

use super::show::{read_task, waited};
use super::{TaskDone, TaskRelease, TaskWait, named, time};
use crate::mcp::Hub;
use crate::tasks::waits::checker::pull_request::{PullRef, is_result, link, waited_on};

impl Hub {
    /// `task_wait`.
    pub(super) async fn task_wait(&self, thread: &ThreadId, args: TaskWait) -> Result<String, String> {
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
        let wait = WaitSpec { kind, on, deadline, review_target: None };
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
        if kind == WaitKind::Command {
            let pool = self.pool.get().and_then(std::sync::Weak::upgrade);
            let (harness, running) = match pool {
                Some(pool) => pool.background_for(thread).await,
                None => (None, Vec::new()),
            };
            let selected = crate::tasks::waits::named(wait.on.as_deref(), running);
            if let Some(on) = wait.on.as_deref()
                && selected.is_empty()
            {
                return Err(format!(
                    "the daemon does not track a background command matching {on} on this thread; use a `time` wait \
                     instead to check work running elsewhere or outside this session"
                ));
            }
            if let Some(pool) = self.pool.get().and_then(std::sync::Weak::upgrade) {
                pool.remember_background(thread, harness, wait.on.as_deref(), selected);
            }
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
            let gaps = read_task(self.task_access()?, &held.task)
                .await
                .ok()
                .and_then(|history| history.task.wait)
                .map_or_default(|wait| wait.gaps);
            let gaps = Self::review_gaps(&gaps);
            let reviewed = match pull_request {
                Some(url) => format!(" They review the pull request {url}."),
                None => match read_task(self.task_access()?, &held.task).await.map(|h| waited_on(&h.task, None)) {
                    Ok(Some(url)) => format!(
                        " They review the latest pull request linked that the forge does not hold closed without \
                         landing, else {url}, the latest linked."
                    ),
                    Ok(None) => " No pull request is linked to the task, so they name only the head: once one is \
                                 open, wait on review again with its URL as `pull_request`."
                        .to_owned(),
                    Err(_) => String::new(),
                },
            };
            format!(
                " The keeper makes or asks again its reviews as the board's review policy names them, children of the \
                 task (`task show` of each), and the wait fires once each is closed, or one asks for changes or \
                 could not be made.{reviewed}{gaps}"
            )
        } else {
            String::new()
        };
        Ok(format!(
            "Task {task} is parked, waiting on {shown}{replaced}; it holds no slot of this ant meanwhile.{reviews}{route}"
        ))
    }

    fn review_gaps(gaps: &[ants_proto::ReviewGap]) -> String {
        if gaps.is_empty() {
            return String::new();
        }
        let text = gaps
            .iter()
            .map(|gap| match gap {
                ants_proto::ReviewGap::Aspect { aspect, reason } => format!("{aspect}: {reason}"),
                ants_proto::ReviewGap::Reviewer { reviewer, reason } => format!("{reviewer}: {reason}"),
            })
            .collect::<Vec<_>>()
            .join("; ");
        format!(" Review gaps: {text}")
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
    pub(super) async fn task_done(&self, thread: &ThreadId, args: TaskDone) -> Result<String, String> {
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
        let change = TaskChange::closed(resolution, args.reason.clone(), verdict);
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
             as failed with the reason. A lead of the board or a human may override with a tracked handoff to a live \
             task with a named owner, or recorded explicit abandonment; otherwise it stays live."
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
    pub(super) async fn task_release(&self, thread: &ThreadId, args: TaskRelease) -> Result<String, String> {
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
