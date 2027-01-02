//! The keeper of the task log ([`Keeper`]): it checks each change ants and humans ask for ([`TaskRequest`]) and
//! appends it to the log, then keeps what is due to whom from the log. `ants keeper` serves it to every requester
//! ([`serve`]), in the queue group [`QUEUE`]; an ant, the CLI or a daemon asks it ([`request`], [`Asker`]), and a
//! daemon without credentials keeps the log itself, with the same checks ([`Asker::local`]).
//!
//! For each request it checks the subject, the op and the expiry; reads the board and the team directory; checks who
//! may make the change ([`Rights`]), what it does to the other tasks ([`TaskSet::check_write`]), the attempt it is
//! made under and the one live attempt ([`Task::apply`]), and that an attempt starts only on a ready task; allots a new
//! task its id; and appends the record expecting both the task's last message and the whole log's last message as its
//! view holds them ([`DirectKv::append`]). A record is so stored only on every task as the log holds it, whichever
//! keepers write: one that lost the race catches up and decides again, or answers [`TaskOutcome::Changed`] to a
//! request naming the task's last record. Each record names its request, so a repeat, to any keeper, is answered from
//! the log with its first answer and stored once.
//!
//! After a change it appends what the board's review policy then needs (`reviews::follow_up`): the review tasks of a
//! task waiting on review, each asked again for a later wait, and the reviews a closed task leaves open closed; and so
//! again when it repairs, for whatever a keeper stopped between two appends left undone.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use ants_client::client::milestones::TASKREAD_WAIT;
use ants_proto::{
    Assignee, Board, BoardPrefix, JsDomain, Link, Requester, Resolution, Rights, ScheduleDecision, TASKADM_REPEAT,
    TASKADM_WAIT, TEAM_DIRECTORY_KEY, Task, TaskChange, TaskDraft, TaskEvent, TaskId, TaskOp, TaskOutcome, TaskReadOp,
    TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute, TaskRecord, TaskRefusal, TaskReply, TaskRequest,
    TaskSet, TeamDirectory, UserId, Uuid, override_reason, subject,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};
use futures::StreamExt as _;
use tokio::sync::{Mutex, Notify};

use super::view::{Moved, View};
use super::{Stores, queue, reviews};
use crate::bus::relayed;
#[cfg(doc)]
use crate::records::direct_kv::DirectKv;
use crate::records::direct_kv::Lookup;
use crate::tasks::waits::checker::pull_request::{told as told_before, waited_on};

mod admins;
pub(super) mod blocker_ledger;
mod duplicates;
pub(in crate::tasks) mod forge;
mod milestones;
mod read;
mod watches;
pub use admins::AdminVerifier;
pub(crate) use forge::canonical::forge_page;
pub use forge::{Announcement, announcement, parked_on_forge};
pub use read::MilestoneReplay;

/// Queue group of the processes answering task changes: one of them takes each request.
pub const QUEUE: &str = "taskadm";
/// How often `ants keeper` writes the queue again from the log: what a lost write left wrong is repaired. A task
/// deferred to a time is made due at that time, by a repair then ([`Keeper::next_undeferred`]).
pub const REPAIR: Duration = Duration::from_secs(60);
/// Answers remembered for requests repeated with the same id; the oldest are forgotten first.
const MAX_ANSWERED: usize = 1024;
/// How often a change is decided again while other changes are stored before it.
const TRIES: usize = 10;
/// How often the queue is written again while other changes are stored meanwhile.
const QUEUE_TRIES: usize = 3;
/// Most changes appended for the review policy after one change, or one repair.
const FOLLOW_UPS: usize = 64;
/// Shortest base of a task id the keeper allots; a longer one when it is taken.
const SHORTEST_BASE: usize = 3;

/// The keeper of the task log of [`Stores`], one view of the log for every request it answers.
pub struct Keeper {
    stores: Stores,
    state: Mutex<State>,
    /// The periodic repair's own view, so it does not hold up decisions while it rebuilds the queue.
    repair: Mutex<View>,
    /// The wake of a stored change that can shorten a periodic repair's sleep.
    repair_wake: Notify,
    /// Queue writers catch up under this lock, then write outside the decisions' lock.
    queue: Mutex<()>,
    /// A repair's failed whole write is owed by the next ordinary writer, whose view is separate.
    queue_dirty: std::sync::atomic::AtomicBool,
    /// Signalled as a change is stored, for the judgment of the waits on the forge to look at the log again.
    forge_wake: Notify,
    /// The forge snapshot shared by reads and the waits engine, separate from the task view's lock.
    forge_cache: forge::Cache,
    #[cfg(test)]
    forge_judged: Notify,
    /// The origin the colony's forge announced, once the keeper read it.
    forge_origin: std::sync::Mutex<Option<String>>,
    /// What admins' proofs are checked against; none takes no one for an admin.
    admins: Option<AdminVerifier>,
    /// Most writes one reconciliation of milestone changes makes ([`milestones::RECONCILE_WRITES`], or a test's).
    reconcile_writes: usize,
    /// The keys of the removals' notices this keeper knows are sent, so each pass looks up only the others.
    removal_notices_sent: std::sync::Mutex<BTreeSet<String>>,
    /// The inputs of the removal previews answered last, for a refused apply to name what moved since.
    previews: milestones::Previews,
    /// A write another keeper wins the race with: stored right before this keeper's next task write, which then loses.
    #[cfg(test)]
    rival: std::sync::Mutex<Option<milestones::Put>>,
    #[cfg(test)]
    interrupted_gate: std::sync::Mutex<Option<tests::Gate>>,
    #[cfg(test)]
    review_rival: std::sync::Mutex<Option<(TaskId, milestones::Put)>>,
    /// A write another keeper wins the race with: stored right before this keeper's next write settling a milestone
    /// change.
    #[cfg(test)]
    rival_settling: std::sync::Mutex<Option<milestones::Put>>,
    #[cfg(test)]
    first_review_rival: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    first_review_race: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    first_review_before_commit: Notify,
    #[cfg(test)]
    first_review_continue: Notify,
    #[cfg(test)]
    late_answer: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    late_answer_stored: Notify,
    #[cfg(test)]
    late_answer_continue: Notify,
    #[cfg(test)]
    repair_race: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    repair_before_queue: Notify,
    #[cfg(test)]
    repair_continue: Notify,
    #[cfg(test)]
    repair_queue_race: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    repair_in_queue: Notify,
    #[cfg(test)]
    repair_queue_continue: Notify,
    #[cfg(test)]
    queue_wait_race: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    queue_waiting: Notify,
    #[cfg(test)]
    invalid_request: Notify,
    #[cfg(test)]
    repair_finished: Notify,
}

#[derive(Default)]
struct State {
    view: View,
    answered: VecDeque<(Uuid, UserId, TaskOutcome)>,
}

/// How a change the keeper decides on its own met the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signed {
    Stored,
    /// Another change was stored first; the view caught up, and the keeper decides again.
    Raced,
    /// The task does not take it as it stands.
    Refused,
}

/// What a change is checked against besides the log.
struct Context {
    board: Board,
    directory: TeamDirectory,
    /// The origin of the colony's forge, once announced: the pull requests of it are stored in its one form.
    forge: Option<String>,
}

/// A record to append, under `key` expecting its last message at `key_last`.
struct Write {
    key: String,
    key_last: u64,
    record: TaskRecord,
}

impl Keeper {
    pub fn new(stores: Stores) -> Self {
        Self {
            stores,
            state: Mutex::default(),
            repair: Mutex::default(),
            repair_wake: Notify::new(),
            queue: Mutex::default(),
            queue_dirty: std::sync::atomic::AtomicBool::new(false),
            forge_wake: Notify::new(),
            forge_cache: forge::Cache::default(),
            #[cfg(test)]
            forge_judged: Notify::new(),
            forge_origin: std::sync::Mutex::default(),
            admins: None,
            reconcile_writes: milestones::RECONCILE_WRITES,
            removal_notices_sent: std::sync::Mutex::default(),
            previews: milestones::Previews::default(),
            #[cfg(test)]
            rival: std::sync::Mutex::default(),
            #[cfg(test)]
            interrupted_gate: std::sync::Mutex::default(),
            #[cfg(test)]
            review_rival: std::sync::Mutex::default(),
            #[cfg(test)]
            rival_settling: std::sync::Mutex::default(),
            #[cfg(test)]
            first_review_rival: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            first_review_race: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            first_review_before_commit: Notify::new(),
            #[cfg(test)]
            first_review_continue: Notify::new(),
            #[cfg(test)]
            late_answer: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            late_answer_stored: Notify::new(),
            #[cfg(test)]
            late_answer_continue: Notify::new(),
            #[cfg(test)]
            repair_race: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            repair_before_queue: Notify::new(),
            #[cfg(test)]
            repair_continue: Notify::new(),
            #[cfg(test)]
            repair_queue_race: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            repair_in_queue: Notify::new(),
            #[cfg(test)]
            repair_queue_continue: Notify::new(),
            #[cfg(test)]
            queue_wait_race: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            queue_waiting: Notify::new(),
            #[cfg(test)]
            invalid_request: Notify::new(),
            #[cfg(test)]
            repair_finished: Notify::new(),
        }
    }

    /// The keeper, making at most `writes` writes per reconciliation: for tests of what the cap leaves pending.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_reconcile_writes(self, writes: usize) -> Self {
        Self { reconcile_writes: writes, ..self }
    }

    /// Store `put` right before this keeper's next task write, as another keeper winning the race would.
    #[cfg(test)]
    fn rival(&self, put: milestones::Put) {
        *self.rival.lock().unwrap() = Some(put);
    }

    /// Store `put` right before this keeper's next write settling a milestone change, as another keeper winning the
    /// race would.
    #[cfg(test)]
    fn rival_settling(&self, put: milestones::Put) {
        *self.rival_settling.lock().unwrap() = Some(put);
    }

    /// The keeper, taking for an admin who `admins` verifies ([`AdminVerifier`]).
    #[must_use]
    pub fn with_admins(self, admins: Option<AdminVerifier>) -> Self {
        Self { admins, ..self }
    }

    /// The keeper of the stores of `js` ([`Stores::open`]).
    pub async fn open(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Self> {
        Ok(Self::new(Stores::open(js, js_domain).await?))
    }

    fn set_forge(&self, origin: Option<String>) {
        *self.forge_origin.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = origin;
    }

    fn forge(&self) -> Option<String> {
        self.forge_origin.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    pub fn stores(&self) -> &Stores {
        &self.stores
    }

    async fn link_forge(
        &self,
        id: &TaskId,
        author: Option<&UserId>,
        link_for: impl Fn(&Task) -> Link,
    ) -> Result<Option<Task>> {
        let mut state = self.state.lock().await;
        let view = &mut state.view;
        for _ in 0..TRIES {
            self.catch_up(view).await?.map_err(anyhow::Error::from)?;
            let Some(task) = view.set.get(id) else { return Ok(None) };
            let link = link_for(task);
            if task.links.iter().any(|linked| linked.covers(&link)) {
                return Ok(Some(task.clone()));
            }
            // A landing names no author: it only records the merge on the link an author's event made.
            let recording = author.is_none() && task.links.iter().any(|linked| linked.records(&link));
            if !recording {
                let Some(author) = author else { return Ok(None) };
                let Some(board) = self.stores.board(&id.board()).await? else { return Ok(None) };
                let directory = self.directory().await?;
                let by = if self.stores.is_human(author).await? {
                    Requester::Human(author.clone())
                } else {
                    Requester::Ant(author.clone())
                };
                let change = TaskChange::Linked { link: link.clone() };
                if let Err(refusal) = (Rights { board: &board, directory: &directory }).may_change(&by, task, &change) {
                    tracing::warn!(task = %id, %author, %refusal, "refusing a forge task link");
                    return Ok(None);
                }
            }
            let change = TaskChange::Linked { link: link.clone() };
            let event = TaskEvent {
                task: id.clone(),
                by: UserId::keeper(),
                at: Utc::now(),
                fence: None,
                request: None,
                change,
            };
            let mut task = match Task::apply(Some(task), &event) {
                Ok(task) => task,
                Err(refusal) => {
                    tracing::warn!(task = %id, %refusal, "invalid forge task link");
                    return Ok(None);
                }
            };
            watches::queue(view, &mut task, &event.change, view.upto + 1);
            let payload = serde_json::to_vec(&TaskRecord { event, task: task.clone() })?;
            if self.stores.tasks.append(&id.key(), payload, view.upto, view.last(id)).await? {
                self.forge_wake.notify_one();
                return Ok(Some(task));
            }
        }
        bail!("task {id} moved repeatedly while linking the pull request")
    }

    /// The assignees of the review tasks of task `id`, including changes another view of the keeper stored.
    async fn reviewers(&self, id: &TaskId) -> Result<Vec<UserId>> {
        let mut state = self.state.lock().await;
        self.catch_up(&mut state.view).await?.map_err(anyhow::Error::from)?;
        let reviews = state.view.set.tasks().filter(|t| t.kind == ants_proto::TaskKind::Review);
        let of_id = reviews.filter(|t| t.id.parent().as_ref() == Some(id));
        Ok(of_id
            .filter_map(|t| match t.assignee.as_ref()? {
                Assignee::Ant { ant } => Some(ant.clone()),
                Assignee::Human { human } => Some(human.clone()),
                Assignee::Team { .. } => None,
            })
            .collect())
    }

    /// The team directory, empty when the bus keeps none.
    async fn directory(&self) -> Result<TeamDirectory> {
        match crate::teams::read(&self.stores.teams).await? {
            Some(read) => read.directory.map_err(|refusal| anyhow::anyhow!("the team directory: {refusal}")),
            None => Ok(TeamDirectory::default()),
        }
    }

    /// Append `change` to task `id` as the keeper, under the attempt of `fence` if any, as the view holds the log, then
    /// write the queue and keep the reviews of what it changed: the keeper's own decisions, as a wait on the forge
    /// fired or a review closed by what the forge records.
    async fn sign(&self, view: &mut View, id: &TaskId, fence: Option<u64>, change: TaskChange) -> Result<Signed> {
        let Some(task) = view.set.get(id) else { return Ok(Signed::Refused) };
        let name = change.name();
        let change = if let TaskChange::Closed { resolution: Resolution::Done, .. } = &change {
            if let Some(url) = result_obligation(&view.set, task) {
                let why = format!(
                    "pull request landing recorded; inherited result {url} still needs an onward handoff or explicit abandonment"
                );
                if task.wait.as_ref().is_some_and(ants_proto::Wait::is_armed) {
                    TaskChange::WaitFired {
                        outcome: ants_proto::WaitOutcome::Fired,
                        output: Some(why),
                        answered_by: None,
                    }
                } else {
                    return Ok(Signed::Refused);
                }
            } else {
                change
            }
        } else {
            change
        };
        let event = TaskEvent { task: id.clone(), by: UserId::keeper(), at: Utc::now(), fence, request: None, change };
        let changed = match Task::apply(Some(task), &event) {
            Ok(changed) => changed,
            Err(refusal) => {
                tracing::info!(task = %id, %refusal, change = name, "a keeper change is refused");
                return Ok(Signed::Refused);
            }
        };
        let payload = serde_json::to_vec(&TaskRecord { event, task: changed })?;
        if !self.stores.tasks.append(&id.key(), payload, view.upto, view.last(id)).await? {
            self.catch_up(view).await?.map_err(anyhow::Error::from)?;
            return Ok(Signed::Raced);
        }
        tracing::info!(task = %id, change = name, "stored a keeper change");
        if let Ok(moved) = self.catch_up(view).await? {
            self.write_queue(view, moved).await;
        }
        if let Err(e) = self.review_boards(view, std::slice::from_ref(id)).await {
            tracing::warn!(task = %id, error = format!("{e:#}"), "keeping the reviews of a task");
        }
        Ok(Signed::Stored)
    }

    /// [`Keeper::review`] of the tasks `ids`, with the boards that name a review policy.
    async fn review_boards(&self, view: &mut View, ids: &[TaskId]) -> Result<()> {
        let mut boards = BTreeMap::new();
        for id in ids {
            let prefix = id.board();
            if !boards.contains_key(&prefix)
                && let Some(board) = self.stores.board(&prefix).await?.filter(|b| !b.reviews.is_empty())
            {
                boards.insert(prefix, board);
            }
        }
        if boards.is_empty() {
            return Ok(());
        }
        let directory = self.directory().await?;
        self.review(view, &boards, &directory, ids).await
    }

    /// Read what the log stored since and write the whole queue from it: how many entries were put or deleted.
    pub async fn repair(&self) -> Result<usize> {
        let mut view = self.repair.lock().await;
        self.catch_up(&mut view).await?.map_err(anyhow::Error::from)?;
        self.reconcile_pending(&mut view).await?;
        if let Err(e) = self.reconcile_watches_now(&mut view).await {
            tracing::warn!(error = format!("{e:#}"), "reconciling the watched pull requests of removals");
        }
        if let Err(e) = self.notify_removals(&view).await {
            tracing::warn!(error = format!("{e:#}"), "telling the leads of removals' watched pull requests");
        }
        self.review_all(&mut view).await?;
        view.set.set_forge(self.forge().as_deref());
        if let Err(error) = self.report_cycles(&mut view).await {
            tracing::warn!(%error, "reporting circular waits");
        }
        #[cfg(test)]
        if self.repair_race.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.repair_before_queue.notify_one();
            self.repair_continue.notified().await;
        }
        let _queue = self.queue.lock().await;
        #[cfg(test)]
        if self.repair_queue_race.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.repair_in_queue.notify_one();
            self.repair_queue_continue.notified().await;
        }
        self.catch_up(&mut view).await?.map_err(anyhow::Error::from)?;
        view.take_policy_moved();
        view.prereqs_moved();
        let written = queue::rebuild(&self.stores, &view.set, &view.policy(), Utc::now()).await;
        if written.is_err() {
            view.rewrite_whole();
            self.queue_dirty.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        written
    }

    /// One keeper note on the first task by id. The log survives changes of keeper, and the
    /// stream precondition on sign prevents concurrent repairs from recording the same alert twice.
    async fn report_cycles(&self, view: &mut View) -> Result<()> {
        let now = Utc::now();
        let mut alerts = Vec::new();
        for path in view.set.wait_cycles(now) {
            let root = path[0].clone();
            let since = path
                .iter()
                .filter_map(|id| view.set.get(id)?.wait.as_ref())
                .filter(|w| w.is_armed())
                .map(|w| w.set_at)
                .max();
            let Some(since) = since else { continue };
            let refusal = TaskRefusal::Cycle { path };
            let note = format!(
                "Circular wait since {since}. Ask the lead to reorder work or replace a circular wait with a timed wait. Keep required reviews. {refusal}"
            );
            alerts.push((root, note.chars().take(ants_proto::MAX_TASK_REASON).collect::<String>()));
        }
        for (id, note) in alerts {
            let Some(history) = self.stores.task(&id).await? else { continue };
            if history.events.iter().any(|(_, event)| {
                event.by == UserId::keeper() && matches!(&event.change, TaskChange::Noted { note: old } if old == &note)
            }) {
                continue;
            }
            match self.sign(view, &id, None, TaskChange::Noted { note: note.clone() }).await? {
                Signed::Stored => tracing::warn!(task = %id, %note, "circular wait"),
                Signed::Raced => break,
                Signed::Refused => {}
            }
        }
        Ok(())
    }

    /// The next time after `since` a task deferred to a time becomes ready, as the view last read the log: the queue is
    /// written again then, so the task is due at its time rather than at the next [`REPAIR`].
    pub async fn next_undeferred(&self) -> Option<DateTime<Utc>> {
        self.next_undeferred_since(Utc::now()).await
    }

    async fn next_undeferred_since(&self, since: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let mut view = self.repair.lock().await;
        match self.catch_up(&mut view).await {
            Ok(Ok(_)) => {}
            Ok(Err(refusal)) => {
                tracing::warn!(%refusal, "reading deferred tasks before the next queue repair");
                return None;
            }
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), "reading deferred tasks before the next queue repair");
                return None;
            }
        }
        let deferred = view.set.tasks().filter(|t| t.state == ants_proto::TaskState::Deferred);
        deferred.filter_map(|t| t.defer_until).filter(|until| *until > since).min()
    }

    /// The answer to `request`, whose subject was checked ([`TaskRequest::check_subject`]): its first answer when it
    /// is a repeat; else the change stored, refused with why, or [`TaskOutcome::Changed`] when the task's last record
    /// is no longer the one the request names. Fails only when a store is unreachable, for the requester to ask again.
    pub async fn answer(&self, request: &TaskRequest) -> Result<TaskOutcome> {
        if request.op.is_blocker_ledger() {
            return self.answer_blocker_ledger(request).await;
        }
        let mut state = self.state.lock().await;
        let first = state.answered.iter().find(|(id, by, _)| *id == request.id && *by == request.by);
        if let Some((.., outcome)) = first {
            return Ok(outcome.clone());
        }
        let outcome = self.settle(&mut state.view, request).await?;
        if state.answered.len() == MAX_ANSWERED {
            state.answered.pop_front();
        }
        state.answered.push_back((request.id, request.by.clone(), outcome.clone()));
        #[cfg(test)]
        if self.late_answer.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.late_answer_stored.notify_one();
            self.late_answer_continue.notified().await;
        }
        Ok(outcome)
    }

    async fn settle(&self, view: &mut View, request: &TaskRequest) -> Result<TaskOutcome> {
        let refused = |refusal: TaskRefusal| Ok(TaskOutcome::Refused { refusal });
        if let Err(refusal) = self.catch_up(view).await? {
            return refused(refusal);
        }
        self.reconcile_pending(view).await?;
        if let Some(stored) = view.stored(&request.id, &request.by) {
            return Ok(milestones::outcome_of(view, stored));
        }
        if request.is_expired(Utc::now()) {
            return refused(TaskRefusal::Expired);
        }
        if let Err(refusal) = request.check_op() {
            return refused(refusal);
        }
        if request.op.is_milestone() {
            return self.settle_milestone(view, request).await;
        }
        let context = match self.context(request).await? {
            Ok(context) => context,
            Err(refusal) => return refused(refusal),
        };
        let admin = admins::check(self.admins.as_ref(), request, Utc::now()).await;
        view.set.set_forge(context.forge.as_deref());
        let mut duplicate = self.duplicate_reads(request).await?;
        let mut busy = request.task().cloned();
        for _ in 0..TRIES {
            let mut write = match self.planned(view, &context, request, &admin, &mut duplicate).await? {
                Ok(write) => write,
                Err(outcome) => return Ok(self.resynced(view, outcome).await),
            };
            if matches!(write.record.event.change, TaskChange::WaitSet { .. })
                && reviews::review_wait(&write.record.task).is_some()
                && let Err(reason) = self.review_request(view, &context, &mut write.record).await?
            {
                return refused(reason);
            }
            if matches!(write.record.event.change, TaskChange::WaitFired { .. }) {
                self.wake_review(view, &mut write.record).await?;
            }
            if let Err(reason) = self.parks_silently(view, &write.record.task, &write.record.event.change).await? {
                return refused(reason);
            }
            if matches!(write.record.event.change, TaskChange::Closed { resolution: Resolution::Done, .. })
                && write.record.task.review.is_some()
                && let Err(reason) = self.check_review_result(view, &write.record.task, &request.by).await?
            {
                return refused(reason);
            }
            let task = write.record.task.id.clone();
            let upto = view.upto;
            #[cfg(test)]
            {
                let rival = self.rival.lock().unwrap().take();
                if let Some(put) = rival {
                    assert!(self.stores.tasks.append(&put.key, put.payload, upto, put.key_last).await?);
                }
            }
            self.loss_before_interruption(view, &mut write, request).await?;
            let payload = serde_json::to_vec(&write.record)?;
            if self.stores.tasks.append(&write.key, payload, upto, write.key_last).await? {
                self.forge_wake.notify_one();
                if matches!(write.record.task.state, ants_proto::TaskState::Deferred) {
                    self.repair_wake.notify_one();
                }
                if let Ok(moved) = self.catch_up(view).await? {
                    self.write_queue(view, moved).await;
                }
                if duplicate.is_some() {
                    self.reconcile_pending(view).await?;
                }
                if !context.board.reviews.is_empty() {
                    let boards = [(context.board.prefix.clone(), context.board.clone())].into();
                    if let Err(e) = self.review(view, &boards, &context.directory, std::slice::from_ref(&task)).await {
                        tracing::warn!(%task, error = format!("{e:#}"), "keeping the reviews of a task");
                    }
                }
                return Ok(TaskOutcome::Applied { task, last: upto + 1 });
            }
            if let Err(refusal) = self.catch_up(view).await? {
                return refused(refusal);
            }
            self.reconcile_pending(view).await?;
            if let Some(stored) = view.stored(&request.id, &request.by) {
                return Ok(milestones::outcome_of(view, stored));
            }
            if let (Some(id), Some(last)) = (request.task(), request.last)
                && view.last(id) != last
            {
                return Ok(TaskOutcome::Changed { task: id.clone() });
            }
            busy = Some(task);
        }
        let task = busy.expect("a task decided on");
        refused(TaskRefusal::Busy { task })
    }

    async fn loss_before_interruption(&self, view: &View, write: &mut Write, request: &TaskRequest) -> Result<()> {
        if !matches!(write.record.event.change, TaskChange::AttemptInterrupted) {
            return Ok(());
        }
        #[cfg(test)]
        {
            let gate = self.interrupted_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.release.acquire().await.unwrap().forget();
            }
        }
        // A Gone event can be durably recorded while this change waits to commit.
        let task = view.task(&write.record.task.id)?;
        if let Some(attempt) = task.live_attempt().filter(|a| Some(a.fence) == request.fence)
            && self.stores.loss_evidence(attempt).await?
        {
            write.record.event.change = TaskChange::AttemptLost;
            write.record.task =
                Task::apply(Some(task), &write.record.event).map_err(|refusal| anyhow::anyhow!("{refusal}"))?;
        }
        Ok(())
    }

    async fn review_request(
        &self,
        view: &View,
        context: &Context,
        record: &mut TaskRecord,
    ) -> Result<Result<(), TaskRefusal>> {
        let pull = Box::pin(forge::review_target(&self.stores.tasks, &record.task)).await?;
        let (task, board, teams) = (&record.task, &context.board, &context.directory);
        let old = view.set.get(&record.task.id);
        let mut disabled = self.disabled_reviewers(view, board, teams, task).await?;
        let evidence = self.request_evidence(task, old, pull.as_deref()).await?;
        let standing = self.request_standing(evidence.as_ref(), &mut disabled).await?;
        let mut gaps = Vec::new();
        for member in evidence.iter().flat_map(|(_, standing)| standing.iter()).filter(|s| !s.known) {
            gaps.push(ants_proto::ReviewGap::Reviewer {
                reviewer: member.member.clone(),
                reason: "unknown: the change request has no full commit".to_owned(),
            });
        }
        let plan = match self.review_plan(view, board, teams, task, pull.as_deref(), forge::ReviewRead::Request).await?
        {
            Ok(Some(plan)) => plan,
            Ok(None) => unreachable!("a review wait was just set"),
            Err(reason) => return Ok(Err(reason)),
        };
        let forge = self.request_forge(task, pull.as_deref(), plan.head.as_deref()).await?;
        let (plan, mut obstacles) = reviews::Round::planned(
            &view.set,
            board,
            task,
            plan.head.clone(),
            forge.as_ref(),
            None,
            &reviews::Reviewers::new(teams, &disabled).with_standing(standing.clone()),
        );
        let policy = board
            .reviews
            .iter()
            .zip(plan.assignees())
            .filter(|(rule, _)| !reviews::gap_aspect(&gaps, &rule.aspect))
            .filter_map(|(_, by)| by.as_ref().and_then(reviews::named_member).cloned())
            .collect();
        let asks = self
            .request_asks(
                view,
                task,
                (pull.as_deref(), plan.head.as_deref()),
                evidence.as_ref(),
                (&disabled, &policy),
                &mut gaps,
            )
            .await?;
        if !asks.is_empty() {
            for (aspect, reason) in std::mem::take(&mut obstacles) {
                gaps.push(ants_proto::ReviewGap::Aspect { aspect, reason });
            }
        } else if let Some(reason) = board.reviews.iter().find_map(|rule| obstacles.get(&rule.aspect)) {
            if let (Some(url), Some(head)) = (pull.as_deref(), plan.head.as_deref()) {
                if forge::has_changes(&self.stores.tasks, url, head).await? {
                    for (aspect, reason) in &obstacles {
                        gaps.push(ants_proto::ReviewGap::Aspect { aspect: aspect.clone(), reason: reason.clone() });
                    }
                }
                self.note_unasked(&task.id, url, head, evidence.is_some(), &gaps).await?;
            }
            return Ok(Err(TaskRefusal::Invalid { why: reason.clone() }));
        }
        if let (Some(url), Some(head)) = (pull.as_deref(), plan.head.as_deref()) {
            self.note_unasked(&task.id, url, head, evidence.is_some(), &gaps).await?;
        }
        if let (Some(url), Some(head)) = (pull.as_deref(), plan.head.as_deref())
            && let Some(failed) = reviews::standing_failed(&view.set, task, head, url, &asks)
        {
            return Ok(Err(TaskRefusal::Invalid {
                why: format!(
                    "review {} failed and needs authorized reopening; ask its reviewer or a lead to reopen it",
                    failed.id
                ),
            }));
        }
        if let Err(reason) = reviews::check_round(&view.set, board, task, &plan, pull.as_ref(), &asks) {
            return Ok(Err(reason));
        }
        if let TaskChange::WaitSet { wait } = &mut record.event.change {
            wait.review_target.clone_from(&pull);
            if pull.is_some()
                && let Some(head) = &plan.head
                && wait.on.is_none()
            {
                wait.on = Some(head.clone());
            }
            let stored = record.task.wait.as_mut().unwrap();
            stored.review_target.clone_from(&wait.review_target);
            stored.on.clone_from(&wait.on);
            stored.standing = asks;
            stored.gaps = gaps;
        }
        Ok(Ok(()))
    }

    async fn request_standing(
        &self,
        evidence: Option<&(String, Vec<reviews::Standing>)>,
        disabled: &mut BTreeSet<UserId>,
    ) -> Result<BTreeSet<UserId>> {
        let mut standing = BTreeSet::new();
        if let Some((account, members)) = evidence {
            for member in members {
                let Some(local) = reviews::standing_local(&member.member, Some(account)) else { continue };
                disabled.extend(self.disabled_members(std::slice::from_ref(&local)).await?);
                if member.known {
                    standing.insert(local);
                }
            }
        }
        Ok(standing)
    }

    async fn note_unasked(
        &self,
        task: &TaskId,
        url: &str,
        head: &str,
        evidence: bool,
        gaps: &[ants_proto::ReviewGap],
    ) -> Result<()> {
        if !evidence {
            return Ok(());
        }
        let reported = gaps
            .iter()
            .filter(
                |gap| !matches!(gap, ants_proto::ReviewGap::Reviewer { reason, .. } if reason.starts_with("unknown:")),
            )
            .cloned()
            .collect();
        forge::first_review::store::note_unasked(&self.stores, task, url, head, reported).await
    }

    async fn request_evidence(
        &self,
        task: &Task,
        old: Option<&Task>,
        url: Option<&str>,
    ) -> Result<Option<(String, Vec<reviews::Standing>)>> {
        let Some(url) = url else { return Ok(None) };
        let head = task
            .wait
            .as_ref()
            .and_then(|w| w.on.as_deref())
            .or_else(|| old.and_then(|t| t.wait.as_ref()).and_then(|w| w.on.as_deref()));
        if let Some(head) = head
            && let Some(evidence) = forge::standing(&self.stores.tasks, url, head).await?
        {
            return Ok(Some(evidence));
        }
        if let Ok(Ok(Some(head))) =
            forge::review_head(&self.stores.tasks, url, None, forge::ReviewRead::Request, Some(&task.id)).await
        {
            return forge::standing(&self.stores.tasks, url, &head.head).await;
        }
        Ok(None)
    }

    async fn request_forge(
        &self,
        task: &Task,
        url: Option<&str>,
        head: Option<&str>,
    ) -> Result<Option<reviews::ReviewHead>> {
        let Some(url) = url else { return Ok(None) };
        Ok(forge::review_head(&self.stores.tasks, url, head, forge::ReviewRead::Request, Some(&task.id))
            .await?
            .ok()
            .flatten())
    }

    async fn request_asks(
        &self,
        view: &View,
        task: &Task,
        target: (Option<&str>, Option<&str>),
        evidence: Option<&(String, Vec<reviews::Standing>)>,
        eligibility: (&BTreeSet<UserId>, &BTreeSet<UserId>),
        gaps: &mut Vec<ants_proto::ReviewGap>,
    ) -> Result<Vec<ants_proto::forge::ForgeMember>> {
        let (url, head) = target;
        let (disabled, policy) = eligibility;
        let mut asks = Vec::new();
        if let Some((account, members)) = evidence {
            for member in members.iter().filter(|s| s.known) {
                let local = reviews::standing_local(&member.member, Some(account));
                if let (Some(url), Some(head)) = (url, head)
                    && reviews::standing_open(&view.set, task, &member.member, url, head)
                {
                    asks.push(member.member.clone());
                    continue;
                }
                if local.as_ref().is_some_and(|local| policy.contains(local)) {
                    continue;
                }
                if let Some(reason) = self.standing_gap(task, &member.member, local.as_ref(), disabled, url).await? {
                    gaps.push(ants_proto::ReviewGap::Reviewer { reviewer: member.member.clone(), reason });
                } else {
                    asks.push(member.member.clone());
                }
            }
        }
        Ok(asks)
    }

    async fn wake_review(&self, view: &View, record: &mut TaskRecord) -> Result<()> {
        let TaskChange::WaitFired { output, .. } = &mut record.event.change else {
            return Ok(());
        };
        let task = &mut record.task;
        let Some(wait) = task.wait.as_ref().filter(|w| w.kind == ants_proto::WaitKind::Review) else {
            return Ok(());
        };
        let mut lines = Vec::new();
        let children =
            view.set.tasks().filter(|child| child.id.parent().as_ref() == Some(&task.id)).cloned().collect::<Vec<_>>();
        let target = reviews::round_target(task, &children).map(str::to_owned);
        let moved = wait
            .review_target
            .as_deref()
            .zip(target.as_deref())
            .is_some_and(|(old, new)| !ants_proto::same_review_pull(old, new));
        let evidence = if let (Some(url), Some(head)) = (target.as_deref(), wait.on.as_deref()) {
            forge::wake_evidence(&self.forge_cache, &self.stores.tasks, task, &children, url, head, moved).await?
        } else {
            forge::WakeEvidence::default()
        };
        for gap in &wait.gaps {
            match gap {
                ants_proto::ReviewGap::Aspect { aspect, reason } => {
                    lines.push(format!("review gap {aspect}: {reason}"));
                }
                ants_proto::ReviewGap::Reviewer { reviewer, reason } => {
                    if !moved {
                        if let Some(line) = evidence.reviewer_line(reviewer) {
                            lines.push(line.to_owned());
                        } else if !evidence.fresh_at_head {
                            lines.push(format!("reviewer {reviewer}: {reason}"));
                        }
                    }
                }
            }
        }
        for line in evidence.lines {
            if !lines
                .iter()
                .any(|old| line.split_once(':').is_some_and(|(prefix, _)| old.starts_with(&format!("{prefix}:"))))
            {
                lines.push(line);
            }
        }
        if !lines.is_empty() {
            let text = format!("{}{}", lines.join("\n"), output.as_ref().map_or_default(|out| format!("\n{out}")));
            let cut = text.char_indices().nth(ants_proto::MAX_TASK_REASON).map_or(text.len(), |(i, _)| i);
            *output = Some(text[..cut].to_owned());
            if let Some(fired) = task.wait.as_mut().and_then(|w| w.fired.as_mut()) {
                fired.output.clone_from(output);
            }
        }
        Ok(())
    }

    /// Refuses a wait on a pull request that `change` sets on `task` when it would park silently
    /// ([`forge::parks_silently`]): its attempt was told of blockers on it that only the ant clears and that still stand.
    async fn parks_silently(&self, view: &View, task: &Task, change: &TaskChange) -> Result<Result<(), TaskRefusal>> {
        let TaskChange::WaitSet { wait: set } = change else { return Ok(Ok(())) };
        if set.kind != ants_proto::WaitKind::PullRequest {
            return Ok(Ok(()));
        }
        let (Some(wait), Some(url)) = (task.wait.as_ref(), waited_on(task, set.on.as_deref())) else {
            return Ok(Ok(()));
        };
        let Some(history) = self.stores.task(&task.id).await? else { return Ok(Ok(())) };
        let Some(told) = told_before(&history, wait.fence, &url) else { return Ok(Ok(())) };
        let why = forge::parks_silently(&self.forge_cache, &self.stores.tasks, &url, told, &view.set).await?;
        Ok(why.map_or(Ok(()), |why| Err(TaskRefusal::Invalid { why })))
    }

    async fn check_review_result(&self, view: &View, review: &Task, by: &UserId) -> Result<Result<(), TaskRefusal>> {
        let Some(of) = &review.review else { return Ok(Ok(())) };
        let url = match (&of.pull_request, review.id.parent().and_then(|parent| view.set.get(&parent))) {
            (Some(url), _) => Some(url.clone()),
            (None, Some(parent)) => Box::pin(forge::review_target(&self.stores.tasks, parent)).await?,
            (None, None) => None,
        };
        let forge = if let Some(url) = url {
            match forge::review_head(&self.stores.tasks, &url, of.head.as_deref(), forge::ReviewRead::Verdict, None)
                .await?
            {
                Ok(forge) => forge,
                Err(why) => return Ok(Err(TaskRefusal::Invalid { why })),
            }
        } else {
            None
        };
        Ok(reviews::check_result(&view.set, review, by, forge.as_ref()))
    }

    /// The next round of reviews of `task` for its wait on review, reviewing pull request `url`, read for `read`: a
    /// request as the wait is set needs the pull request open, a follow-up on a wait set before takes it landed too.
    async fn review_plan(
        &self,
        view: &View,
        board: &Board,
        directory: &TeamDirectory,
        task: &Task,
        url: Option<&str>,
        read: forge::ReviewRead,
    ) -> Result<Result<Option<reviews::Round>, TaskRefusal>> {
        let Some(wait) = reviews::review_wait(task) else { return Ok(Ok(None)) };
        if let Err(reason) = reviews::check_wait(board, task) {
            return Ok(Err(reason));
        }
        let forge = if let Some(url) = url {
            match Box::pin(forge::review_head(&self.stores.tasks, url, wait.on.as_deref(), read, Some(&task.id)))
                .await?
            {
                Ok(Some(pull)) => {
                    if reviews::head_moved(&view.set, task, wait.set_at, url, &pull.head) {
                        return Ok(Err(TaskRefusal::Invalid {
                            why: "the pull request head changed. Request review again for the current head".to_owned(),
                        }));
                    }
                    Some(pull)
                }
                Ok(None) => None,
                Err(why) => return Ok(Err(TaskRefusal::Invalid { why })),
            }
        } else {
            None
        };
        if read == forge::ReviewRead::Request
            && let Some(failed) = reviews::failed_for(
                &view.set,
                board,
                task,
                forge.as_ref().map(|pull| pull.head.as_str()).or(wait.on.as_deref()),
                url,
            )
        {
            return Ok(Err(TaskRefusal::Invalid {
                why: format!(
                    "review {} failed and needs authorized reopening; ask its reviewer or a lead to reopen it",
                    failed.id
                ),
            }));
        }
        let disabled = self.disabled_reviewers(view, board, directory, task).await?;
        let (standing, partial) =
            self.standing_policy(view, task, url, forge.as_ref().map(|h| h.head.as_str())).await?;
        if partial && read == forge::ReviewRead::Request {
            Ok(Ok(Some(
                reviews::Round::planned(
                    &view.set,
                    board,
                    task,
                    wait.on.clone(),
                    forge.as_ref(),
                    None,
                    &reviews::Reviewers::new(directory, &disabled).with_standing(standing),
                )
                .0,
            )))
        } else {
            if read == forge::ReviewRead::FollowUp
                && wait.gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Aspect { .. }))
            {
                let requested = board
                    .reviews
                    .iter()
                    .filter(|rule| !reviews::gap_aspect(&wait.gaps, &rule.aspect))
                    .map(|rule| rule.aspect.clone())
                    .collect::<Vec<_>>();
                let (round, obstacles) = reviews::Round::planned(
                    &view.set,
                    board,
                    task,
                    wait.on.clone(),
                    forge.as_ref(),
                    Some(&requested),
                    &reviews::Reviewers::new(directory, &disabled).with_standing(standing),
                );
                if let Some(reason) = requested.iter().find_map(|aspect| obstacles.get(aspect)) {
                    return Ok(Err(TaskRefusal::Invalid { why: reason.clone() }));
                }
                return Ok(Ok(Some(round)));
            }
            Ok(reviews::Round::plan_standing(
                &view.set,
                board,
                task,
                wait.on.clone(),
                forge.as_ref(),
                &reviews::Reviewers::new(directory, &disabled).with_standing(standing),
            )
            .map(Some))
        }
    }

    async fn standing_policy(
        &self,
        view: &View,
        task: &Task,
        url: Option<&str>,
        head: Option<&str>,
    ) -> Result<(BTreeSet<UserId>, bool)> {
        let mut standing = BTreeSet::new();
        let mut partial = false;
        if let (Some(url), Some(head)) = (url, head)
            && let Some((account, members)) = forge::standing(&self.stores.tasks, url, head).await?
        {
            partial = true;
            for member in members.iter().filter(|s| s.known) {
                if let Some(local) = reviews::standing_local(&member.member, Some(&account))
                    && !task.wait.as_ref().is_some_and(|w| {
                        w.standing.contains(&member.member)
                            && w.review_target.as_deref().is_none_or(|old| ants_proto::same_review_pull(old, url))
                    })
                    && !view.set.tasks().any(|r| {
                        r.id.parent().as_ref() == Some(&task.id)
                            && r.review.as_ref().is_some_and(|of| {
                                of.standing.as_ref() == Some(&member.member)
                                    && of.head.as_deref().is_some_and(|old| ants_proto::ReviewOf::same_head(old, head))
                                    && of
                                        .pull_request
                                        .as_deref()
                                        .is_some_and(|old| ants_proto::same_review_pull(old, url))
                            })
                    })
                {
                    standing.insert(local);
                }
            }
        }
        Ok((standing, partial))
    }

    async fn standing_humans(
        &self,
        asks: &[(ants_proto::forge::ForgeMember, Option<String>)],
    ) -> Result<BTreeSet<UserId>> {
        let mut humans = BTreeSet::new();
        for (member, _) in asks {
            if self.stores.is_human(member.member()).await? {
                humans.insert(member.member().clone());
            }
        }
        Ok(humans)
    }

    async fn disabled_members(&self, members: &[UserId]) -> Result<BTreeSet<UserId>> {
        let colony = self.stores.tasks.exact_bucket(ants_proto::COLONY_BUCKET).await?;
        let mut disabled = BTreeSet::new();
        for ant in members {
            if let Lookup::Value(value) = colony.lookup(ant.as_str()).await?
                && crate::colony::entry_in(ant.as_str(), &value).is_some_and(|entry| !entry.dispatches())
            {
                disabled.insert(ant.clone());
            }
        }
        Ok(disabled)
    }

    async fn standing_gap(
        &self,
        task: &Task,
        member: &ants_proto::forge::ForgeMember,
        local: Option<&UserId>,
        disabled: &BTreeSet<UserId>,
        url: Option<&str>,
    ) -> Result<Option<String>> {
        let Some(local) = local else {
            return Ok(Some(format!("foreign reviewer: ask {member} on the pull request {}", url.unwrap_or_default())));
        };
        if reviews::author(task) == local {
            return Ok(Some(format!("task worker {local}: another ant takes the task")));
        }
        if let Some(url) = url
            && let Ok(Some(head)) = forge::review_head(
                &self.stores.tasks,
                url,
                task.wait
                    .as_ref()
                    .filter(|w| w.review_target.as_deref().is_none_or(|old| ants_proto::same_review_pull(old, url)))
                    .and_then(|w| w.on.as_deref()),
                forge::ReviewRead::Request,
                Some(&task.id),
            )
            .await?
        {
            if head.author.as_ref() == Some(local) {
                return Ok(Some(format!("pull request author {local}: ask who runs the forge")));
            }
            if head.last_pusher.as_ref() == Some(local) {
                return Ok(Some(format!("last pusher {local}: another member pushes a new head")));
            }
        }
        if disabled.contains(local) {
            return Ok(Some(format!("dispatch off for {local}: turn it on")));
        }
        if !self.stores.is_ant(local).await? && !self.stores.is_human(local).await? {
            return Ok(Some(format!(
                "retired reviewer {local}: dismiss the request where the forge allows it; a replacement must link the unanswered request"
            )));
        }
        Ok(None)
    }

    /// The ants of this board's review rules, and its existing reviewers, whose colony entry explicitly disables
    /// task dispatch. A missing entry, or no colony bucket, leaves dispatch at its default.
    async fn disabled_reviewers(
        &self,
        view: &View,
        board: &Board,
        directory: &TeamDirectory,
        task: &Task,
    ) -> Result<BTreeSet<UserId>> {
        let mut ants = BTreeSet::new();
        for rule in &board.reviews {
            match &rule.by {
                Assignee::Ant { ant } => {
                    ants.insert(ant.clone());
                }
                Assignee::Team { team } => {
                    ants.extend(directory.ants_under(team));
                }
                Assignee::Human { .. } => {}
            }
            if let Some(Assignee::Ant { ant }) = &rule.alternate {
                ants.insert(ant.clone());
            }
        }
        for child in
            view.set.tasks().filter(|child| child.id.parent().as_ref() == Some(&task.id) && child.review.is_some())
        {
            if let Some(Assignee::Ant { ant }) = &child.assignee {
                ants.insert(ant.clone());
            }
        }
        if ants.is_empty() {
            return Ok(BTreeSet::new());
        }
        let colony = self.stores.tasks.exact_bucket(ants_proto::COLONY_BUCKET).await?;
        let mut disabled = BTreeSet::new();
        for ant in ants {
            if let Lookup::Value(value) = colony.lookup(ant.as_str()).await?
                && crate::colony::entry_in(ant.as_str(), &value).is_some_and(|entry| !entry.dispatches())
            {
                disabled.insert(ant);
            }
        }
        Ok(disabled)
    }

    /// Append, one at a time, what the reviews of the tasks `ids` need ([`reviews::follow_up`]), with the boards
    /// `boards` and the teams of `directory`, each decided on the log as `view` holds it, and write the queue of what
    /// each moved. A change refused stops it, logged; the next repair tries again.
    async fn review(
        &self,
        view: &mut View,
        boards: &BTreeMap<BoardPrefix, Board>,
        directory: &TeamDirectory,
        ids: &[TaskId],
    ) -> Result<()> {
        for _ in 0..FOLLOW_UPS {
            let mut next = None;
            let mut fence = None;
            for id in ids {
                let (Some(task), Some(board)) = (view.set.get(id), boards.get(&id.board())) else { continue };
                let pull = Box::pin(forge::review_target(&self.stores.tasks, task)).await?;
                if let Some(url) = pull.as_deref()
                    && let Some(head) = forge::not_open(&self.stores.tasks, url).await?
                    && let Some(next_close) = reviews::standing_close(
                        &view.set,
                        task,
                        None,
                        Some(&head),
                        None,
                        None,
                        &forge::verdicts_at(&self.stores.tasks, url, &head).await?,
                    )
                {
                    next = Some(next_close);
                    break;
                }
                if let Some(wait) = reviews::review_wait(task)
                    && wait
                        .review_target
                        .as_deref()
                        .zip(pull.as_deref())
                        .is_some_and(|(old, new)| !ants_proto::same_review_pull(old, new))
                    && !board.reviews.is_empty()
                    && board.reviews.iter().all(|rule| reviews::gap_aspect(&wait.gaps, &rule.aspect))
                {
                    fence = Some(wait.fence);
                    next = Some(reviews::FollowUp {
                        task: id.clone(),
                        by: UserId::keeper(),
                        change: TaskChange::WaitFired {
                            outcome: ants_proto::WaitOutcome::CannotFire,
                            output: Some("the pull request under review changed; wait on review again".to_owned()),
                            answered_by: None,
                        },
                    });
                    break;
                }
                match self
                    .review_plan(view, board, directory, task, pull.as_deref(), forge::ReviewRead::FollowUp)
                    .await?
                {
                    Ok(plan) => {
                        next = reviews::follow_up(
                            &view.set,
                            board,
                            task,
                            view.last_child(id),
                            plan.as_ref(),
                            pull.clone(),
                        );
                        if next.is_none()
                            && let (Some(plan), Some(url), Some(head)) =
                                (plan.as_ref(), pull.as_deref(), plan.as_ref().and_then(|plan| plan.head.as_deref()))
                        {
                            next = self.standing_next(view, board, task, plan, (url, head)).await?;
                        }
                        if next.is_none() && reviews::review_wait(task).is_none() {
                            next = self.standing_without_wait(view, task, pull.as_deref()).await?;
                        }
                    }
                    Err(reason) => {
                        fence = reviews::review_wait(task).map(|wait| wait.fence);
                        next = Some(reviews::FollowUp {
                            task: id.clone(),
                            by: UserId::keeper(),
                            change: TaskChange::WaitFired {
                                outcome: ants_proto::WaitOutcome::CannotFire,
                                output: Some(reason.to_string()),
                                answered_by: None,
                            },
                        });
                    }
                }
                if next.is_some() {
                    break;
                }
            }
            let Some(next) = next else { return Ok(()) };
            if self.append_review(view, next, fence).await?.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn standing_next(
        &self,
        view: &View,
        board: &Board,
        task: &Task,
        plan: &reviews::Round,
        (url, head): (&str, &str),
    ) -> Result<Option<reviews::FollowUp>> {
        let evidence = forge::standing(&self.stores.tasks, url, head).await?;
        let Some(wait) = reviews::review_wait(task) else {
            return Ok(reviews::standing_close(
                &view.set,
                task,
                Some(url),
                Some(head),
                evidence.as_ref().map(|(_, members)| members.as_slice()),
                None,
                &forge::verdicts_at(&self.stores.tasks, url, head).await?,
            ));
        };
        let moved = wait.review_target.as_deref().is_some_and(|old| !ants_proto::same_review_pull(old, url));
        let mut asks = if moved {
            Vec::new()
        } else {
            wait.standing.iter().cloned().map(|member| (member, None)).collect::<Vec<_>>()
        };
        if let Some((account, members)) = &evidence {
            let mut gaps = Vec::new();
            for gap in &wait.gaps {
                if let ants_proto::ReviewGap::Aspect { aspect, reason } = gap
                    && let Some(gap) =
                        forge::first_review::store::unasked_aspect(self, view, task, url, head, aspect, reason).await?
                {
                    gaps.push(gap);
                }
            }
            for member in members.iter().filter(|s| s.known) {
                let local = reviews::standing_local(&member.member, Some(account));
                if reviews::standing_open(&view.set, task, &member.member, url, head) {
                    if !asks.iter().any(|(old, _)| old == &member.member) {
                        asks.push((member.member.clone(), Some(member.sha.clone())));
                    }
                    continue;
                }
                let policy = local.as_ref().is_some_and(|local| board.reviews.iter().zip(plan.assignees()).any(|(rule, by)| !reviews::gap_aspect(&wait.gaps, &rule.aspect) && by.as_ref().is_some_and(|by| matches!(by, Assignee::Ant { ant } | Assignee::Human { human: ant } if ant == local))));
                if (policy || asks.iter().any(|(old, _)| old == &member.member)) && !wait.gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, .. } if reviewer == &member.member)) {
                    continue;
                }
                let disabled = if let Some(local) = &local {
                    self.disabled_members(std::slice::from_ref(local)).await?
                } else {
                    BTreeSet::new()
                };
                if let Some(reason) =
                    self.standing_gap(task, &member.member, local.as_ref(), &disabled, Some(url)).await?
                {
                    if !gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, .. } if reviewer == &member.member)) {
                        gaps.push(ants_proto::ReviewGap::Reviewer { reviewer: member.member.clone(), reason });
                    }
                } else {
                    asks.push((member.member.clone(), Some(member.sha.clone())));
                }
            }
            forge::first_review::store::note_unasked_from(&self.stores, &task.id, url, head, gaps, Some(view.upto))
                .await?;
        }
        let next = reviews::standing_follow_up(
            &view.set,
            task,
            view.last_child(&task.id),
            url,
            head,
            &asks,
            &self.standing_humans(&asks).await?,
        );
        if next.is_some() {
            return Ok(next);
        }
        let selected = asks.iter().map(|(member, _)| member.clone()).collect::<Vec<_>>();
        Ok(reviews::standing_close(
            &view.set,
            task,
            Some(url),
            Some(head),
            evidence.as_ref().map(|(_, members)| members.as_slice()),
            Some(&selected),
            &forge::verdicts_at(&self.stores.tasks, url, head).await?,
        ))
    }

    async fn standing_without_wait(
        &self,
        view: &View,
        task: &Task,
        pull: Option<&str>,
    ) -> Result<Option<reviews::FollowUp>> {
        let head = if let Some(url) = pull {
            forge::review_head(&self.stores.tasks, url, None, forge::ReviewRead::FollowUp, Some(&task.id))
                .await?
                .ok()
                .flatten()
                .map(|h| h.head)
        } else {
            None
        };
        let evidence = if let (Some(url), Some(head)) = (pull, head.as_deref()) {
            forge::standing(&self.stores.tasks, url, head).await?
        } else {
            None
        };
        Ok(reviews::standing_close(
            &view.set,
            task,
            pull,
            head.as_deref(),
            evidence.as_ref().map(|(_, members)| members.as_slice()),
            None,
            &if let (Some(url), Some(head)) = (pull, head.as_deref()) {
                forge::verdicts_at(&self.stores.tasks, url, head).await?
            } else {
                Vec::new()
            },
        ))
    }

    /// Guarded review append shared by explicit and automatic rounds. A lost stream precondition is caught up
    /// before the next decision; it never changes an author's wait.
    async fn append_review(
        &self,
        view: &mut View,
        next: reviews::FollowUp,
        fence: Option<u64>,
    ) -> Result<Result<(), TaskRefusal>> {
        let event = TaskEvent {
            task: next.task.clone(),
            by: next.by,
            at: Utc::now(),
            fence,
            request: None,
            change: next.change,
        };
        let prev = view.set.get(&next.task);
        let checked = Task::apply(prev, &event).and_then(|task| {
            if prev.is_none()
                || matches!(
                    event.change,
                    TaskChange::ReviewAsked { .. } | TaskChange::Assigned { .. } | TaskChange::Released { .. }
                )
            {
                view.set.check_write(&task)?;
            }
            Ok(task)
        });
        let task = match checked {
            Ok(task) => task,
            Err(refusal) => {
                tracing::warn!(task = %next.task, %refusal, "a change the review policy needs is refused");
                return Ok(Err(refusal));
            }
        };
        let payload = serde_json::to_vec(&TaskRecord { event, task })?;
        #[cfg(test)]
        {
            let rival = self.review_rival.lock().unwrap().take();
            if let Some((trigger, put)) = rival {
                if trigger == next.task {
                    assert!(self.stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await?);
                } else {
                    *self.review_rival.lock().unwrap() = Some((trigger, put));
                }
            }
        }
        let stored = self.stores.tasks.append(&next.task.key(), payload, view.upto, view.last(&next.task)).await?;
        if stored {
            tracing::info!(task = %next.task, "changed a review as the board's review policy needs");
        }
        match self.catch_up(view).await? {
            Ok(moved) => self.write_queue(view, moved).await,
            Err(refusal) => return Err(refusal.into()),
        }
        Ok(Ok(()))
    }

    /// [`Keeper::review`] of every task whose reviews may need a change: waiting on review, closed with a review open,
    /// or with an open review naming another pull request than the one its reviews review ([`forge::review_target`]).
    async fn review_all(&self, view: &mut View) -> Result<()> {
        let mut ids: BTreeSet<TaskId> = view
            .set
            .tasks()
            .filter(|t| t.wait.as_ref().is_some_and(|w| w.is_armed() && w.kind == ants_proto::WaitKind::Review))
            .map(|t| t.id.clone())
            .collect();
        let parents: BTreeSet<TaskId> = view
            .set
            .tasks()
            .filter(|t| t.review.is_some() && !t.state.is_closed())
            .filter_map(|t| t.id.parent())
            .filter(|p| !ids.contains(p))
            .collect();
        for id in parents {
            let Some(parent) = view.set.get(&id) else { continue };
            if parent.state.is_closed() {
                ids.insert(id);
                continue;
            }
            let pull_request = Box::pin(forge::review_target(&self.stores.tasks, parent)).await?;
            if reviews::stale_pull_request(&view.set, parent, pull_request.as_ref()).is_some()
                || view.set.tasks().any(|t| {
                    t.id.parent().as_ref() == Some(&id)
                        && t.kind == ants_proto::TaskKind::Review
                        && !t.state.is_closed()
                        && t.review.as_ref().is_some_and(|of| of.standing.is_some())
                })
            {
                ids.insert(id);
            }
        }
        if ids.is_empty() {
            return Ok(());
        }
        let boards: BTreeMap<BoardPrefix, Board> =
            self.stores.boards().await?.into_iter().map(|b| (b.prefix.clone(), b)).collect();
        let directory = self.directory().await?;
        let ids: Vec<TaskId> = ids.into_iter().collect();
        self.review(view, &boards, &directory, &ids).await
    }

    /// Take what the log stored since the view last did: the tasks it changed, or [`TaskRefusal::NoLog`] on a bus
    /// keeping no [`ants_proto::TASKS_BUCKET`].
    async fn catch_up(&self, view: &mut View) -> Result<Result<Vec<Moved>, TaskRefusal>> {
        match view.catch_up(&self.stores.tasks).await {
            Ok(moved) => Ok(Ok(moved)),
            Err(e) => match self.stores.tasks.lookup("probe.none").await {
                Ok(Lookup::NoBucket) => Ok(Err(TaskRefusal::NoLog)),
                _ => Err(e.context("reading the task log")),
            },
        }
    }

    /// `outcome`, once the queue entry of a task whose start or stall the milestone policy refused is written again.
    async fn resynced(&self, view: &mut View, outcome: TaskOutcome) -> TaskOutcome {
        if let TaskOutcome::Refused {
            refusal: TaskRefusal::MilestoneHeld { task, .. } | TaskRefusal::QueueStale { task },
        } = &outcome
        {
            self.resync(view, task).await;
        }
        outcome
    }

    /// Write again the queue entry of `task`, whose start or stall the milestone policy refused, as `view` holds the
    /// log: the entry a missed write left stale is put at the policy's sequence, or deleted while the policy holds the
    /// task, so the dispatcher and the leads stop acting on it. A whole write still owed goes first. Best effort, as
    /// [`Keeper::write_queue`].
    async fn resync(&self, view: &mut View, task: &TaskId) {
        if view.policy_moved() {
            self.write_queue(view, Vec::new()).await;
            return;
        }
        let _queue = self.queue.lock().await;
        match self.catch_up(view).await {
            Ok(Ok(_)) => {}
            Ok(Err(refusal)) => {
                tracing::warn!(%task, %refusal, "reading the log before resyncing a queue entry");
                view.rewrite_whole();
                return;
            }
            Err(e) => {
                tracing::warn!(%task, error = format!("{e:#}"), "reading the log before resyncing a queue entry");
                view.rewrite_whole();
                return;
            }
        }
        let (policy, now) = (view.policy(), Utc::now());
        let touched = BTreeSet::from([task.clone()]);
        if let Err(e) = queue::sync(&self.stores, &view.set, &policy, &touched, now).await {
            tracing::warn!(%task, error = format!("{e:#}"), "writing the queue entry of a task the policy refused");
            view.rewrite_whole();
        }
    }

    /// Write the queue entries of the tasks `moved` touched, with those whose standing as a milestone's prerequisite
    /// moved, or the queue whole when a milestone or the focus moved, again while other changes are stored meanwhile,
    /// which their keepers write too: best effort, as [`Keeper::repair`] writes it whole again.
    async fn write_queue(&self, view: &mut View, mut moved: Vec<Moved>) {
        #[cfg(test)]
        if self.queue_wait_race.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.queue_waiting.notify_one();
        }
        let _queue = self.queue.lock().await;
        if self.queue_dirty.swap(false, std::sync::atomic::Ordering::SeqCst) {
            view.rewrite_whole();
        }
        match self.catch_up(view).await {
            Ok(Ok(new)) => moved.extend(new),
            Ok(Err(refusal)) => {
                tracing::warn!(%refusal, "reading the log before writing what is due");
                view.rewrite_whole();
                return;
            }
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "reading the log before writing what is due");
                view.rewrite_whole();
                return;
            }
        }
        let mut touched = BTreeSet::new();
        for _ in 0..QUEUE_TRIES {
            let whole = view.take_policy_moved();
            touched.extend(view.touched(&moved));
            touched.extend(view.prereqs_moved());
            let (policy, now) = (view.policy(), Utc::now());
            let written = if whole {
                queue::rebuild(&self.stores, &view.set, &policy, now).await
            } else {
                queue::sync(&self.stores, &view.set, &policy, &touched, now).await
            };
            if let Err(e) = written {
                tracing::warn!(error = format!("{e:#}"), "writing what is due");
                view.rewrite_whole();
                return;
            }
            moved = match self.catch_up(view).await {
                Ok(Ok(moved)) if !moved.is_empty() || view.policy_moved() => moved,
                _ => return,
            };
        }
    }

    /// The board of the task `request` changes or creates, the team directory, and that the assignee it names is an
    /// ant, a team or a human of the bus.
    async fn context(&self, request: &TaskRequest) -> Result<Result<Context, TaskRefusal>> {
        let (prefix, assignee) = match &request.op {
            TaskOp::Create { board, draft, .. } => (board.clone(), draft.assignee.as_ref()),
            TaskOp::Change { task, change } => {
                let to = match change {
                    TaskChange::Assigned { to, .. } | TaskChange::Released { to, .. } => to.as_ref(),
                    _ => None,
                };
                (task.board(), to)
            }
            _ => unreachable!("ledger requests use the blocker ledger"),
        };
        let Some(board) = self.stores.board(&prefix).await? else {
            return Ok(Err(TaskRefusal::NoSuchBoard { board: prefix }));
        };
        let directory = match crate::teams::read(&self.stores.teams).await? {
            None => TeamDirectory::default(),
            Some(read) => match read.directory {
                Ok(directory) => directory,
                Err(refusal) => {
                    let why = refusal.to_string();
                    return Ok(Err(TaskRefusal::Unreadable { key: TEAM_DIRECTORY_KEY.to_owned(), why }));
                }
            },
        };
        let unknown = match assignee {
            Some(Assignee::Ant { ant }) if !self.stores.is_ant(ant).await? => Some(format!("no ant {ant} on the bus")),
            Some(Assignee::Team { team }) if !directory.is_team(team) => Some(format!("no team {team}")),
            Some(Assignee::Human { human }) if !self.stores.is_human(human).await? => {
                Some(format!("no human {human} on the bus"))
            }
            _ => None,
        };
        if let Some(why) = unknown {
            return Ok(Err(TaskRefusal::Invalid { why }));
        }
        Ok(Ok(Context { board, directory, forge: self.forge() }))
    }
}

impl Keeper {
    /// The write `request` makes, decided on `view` and, for a close as a duplicate, planned with `duplicate` once
    /// every human the plan asks of is looked up; the outcome when it is refused.
    async fn planned(
        &self,
        view: &View,
        context: &Context,
        request: &TaskRequest,
        admin: &admins::Admin,
        duplicate: &mut Option<duplicates::Reads>,
    ) -> Result<Result<Write, TaskOutcome>> {
        loop {
            let mut write = match decide(view, context, request, admin, Utc::now()) {
                Ok(write) => write,
                Err(outcome) => return Ok(Err(outcome)),
            };
            let Some(reads) = duplicate else { return Ok(Ok(write)) };
            let planned = duplicates::plan(view, reads, request, &mut write);
            if !reads.learn(&self.stores).await? {
                return Ok(planned.map(|()| write).map_err(|refusal| TaskOutcome::Refused { refusal }));
            }
        }
    }
}

/// The record `request` appends to the log as `view` holds it at `now`, or the answer it gets without one, with
/// `admin` the admin its proof showed. The proof itself is never stored.
fn decide(
    view: &View,
    context: &Context,
    request: &TaskRequest,
    admin: &admins::Admin,
    now: DateTime<Utc>,
) -> Result<Write, TaskOutcome> {
    let refused = |refusal: TaskRefusal| TaskOutcome::Refused { refusal };
    let by = request.requester();
    let rights = Rights { board: &context.board, directory: &context.directory };
    let event = |task: &TaskId, change: TaskChange| TaskEvent {
        task: task.clone(),
        by: request.by.clone(),
        at: now,
        fence: request.fence,
        request: Some(request.id),
        change,
    };
    match &request.op {
        TaskOp::Create { board, parent, draft } => {
            // What a webhook creates comes from outside trust, whatever its draft says.
            let webhook = TaskDraft { untrusted: true, ..draft.clone() };
            let draft = if request.webhook { &webhook } else { draft };
            let parent_task = match parent {
                Some(parent) if parent.board() != *board => {
                    let why = format!("{parent} is not on board {board}");
                    return Err(refused(TaskRefusal::Invalid { why }));
                }
                Some(parent) => Some(view.task(parent).map_err(refused)?),
                None => None,
            };
            rights.may_create(&by, draft, parent_task).map_err(refused)?;
            let id = match parent {
                Some(parent) => {
                    let invalid = |e: ants_proto::Error| TaskRefusal::Invalid { why: e.to_string() };
                    parent.child(view.last_child(parent) + 1).map_err(invalid).map_err(refused)?
                }
                None => allot(view, board, &request.id).map_err(refused)?,
            };
            let event = event(&id, TaskChange::Created { draft: draft.clone() });
            let task = Task::apply(None, &event).map_err(refused)?;
            view.set.check_write(&task).map_err(refused)?;
            Ok(Write { key: id.key(), key_last: 0, record: TaskRecord { event, task } })
        }
        TaskOp::Change { task: id, change } => {
            let task = view.task(id).map_err(refused)?;
            let last = view.last(id);
            if request.last.is_some_and(|asked| asked != last) {
                return Err(TaskOutcome::Changed { task: id.clone() });
            }
            admins::may_change(&rights, request, task, admin).map_err(refused)?;
            let stored = forge::canonical::change(change, context.forge.as_deref())
                .map_err(|why| refused(TaskRefusal::Invalid { why }))?;
            if request.fence.is_some()
                && forge::canonical::already_linked(task, change, stored.as_ref())
                    .map_err(|why| refused(TaskRefusal::Invalid { why }))?
            {
                task.check_fence(request.fence).map_err(refused)?;
                return Err(TaskOutcome::Applied { task: id.clone(), last });
            }
            let change = stored.as_ref().unwrap_or(change);
            if matches!(change, TaskChange::AttemptNoTrail { .. } | TaskChange::AttemptTrailRun { .. })
                && let Some(attempt) = task.live_attempt().filter(|a| Some(a.fence) == request.fence)
                && request.thread_id.as_ref() != Some(&attempt.thread)
            {
                return Err(refused(TaskRefusal::Invalid {
                    why: format!("the trail rule of task {id} is met only from its attempt's thread"),
                }));
            }
            if matches!(change, TaskChange::AttemptNoTrail { .. }) && !task.untrusted {
                return Err(refused(TaskRefusal::Invalid { why: super::note::no_trail_refused(id) }));
            }
            if let TaskChange::WaitSet { wait } = change
                && wait.kind == ants_proto::WaitKind::Review
            {
                reviews::check_wait(&context.board, task).map_err(refused)?;
            }
            let mut change = change.clone();
            let mut stored = event(id, change.clone());
            // The trail rule and the other refusals of the fold come first: a close as done of a task whose result
            // has not landed is then refused for a requester who manages no board, and a lead's or a human's marked.
            let mut changed = Task::apply(Some(task), &stored).map_err(refused)?;
            if result_change(&view.set, task, &mut change, rights.manages(&by)).map_err(refused)? {
                stored = event(id, change.clone());
                changed = Task::apply(Some(task), &stored).map_err(refused)?;
            }
            check_start(view, &context.board, task, &change, now).map_err(refused)?;
            if changed.deps != task.deps
                || matches!(change, TaskChange::WaitSet { .. })
                || changed.unlanded_result() != task.unlanded_result()
                || (task.state.is_closed() && !changed.state.is_closed())
            {
                view.set.check_write(&changed).map_err(refused)?;
            }
            watches::queue(view, &mut changed, &change, view.upto + 1);
            Ok(Write { key: id.key(), key_last: last, record: TaskRecord { event: stored, task: changed } })
        }
        _ => unreachable!("ledger requests use the blocker ledger"),
    }
}

fn result_obligation(set: &TaskSet, task: &Task) -> Option<String> {
    set.result_incoming(&task.id).into_iter().find(|url| {
        let result = task.result_for(url);
        if result.is_some_and(|r| r.abandoned.is_some()) {
            return false;
        }
        let Some(target) = result.and_then(|r| r.handoff.as_ref()) else { return true };
        handoff_target(set, target, url).is_err()
    })
}

fn result_change(set: &TaskSet, task: &Task, change: &mut TaskChange, manages: bool) -> Result<bool, TaskRefusal> {
    if let TaskChange::Closed { resolution, reason, .. } = change {
        let latest = task.unlanded_result();
        let mut obligations = set.result_incoming(&task.id);
        if *resolution == Resolution::Done
            && let Some(url) = latest
        {
            if !manages {
                return Err(TaskRefusal::ResultUnlanded { task: task.id.clone(), url: url.to_owned() });
            }
            if !obligations.iter().any(|u| u == url) {
                obligations.push(url.to_owned());
            }
        }
        let mut marked = false;
        for url in obligations {
            let result = task.result_for(&url);
            if result.is_some_and(|r| r.abandoned.is_some()) {
                if *resolution == Resolution::Done && latest == Some(url.as_str()) {
                    *reason = override_reason(&url, reason);
                    marked = true;
                }
                continue;
            }
            let Some(target) = result.and_then(|r| r.handoff.as_ref()) else {
                return Err(handoff_required(&task.id, &url));
            };
            handoff_target(set, target, &url)?;
            if *resolution == Resolution::Done && !manages {
                continue;
            }
            if *resolution == Resolution::Done {
                *reason = override_reason(&url, reason);
                marked = true;
            }
        }
        return Ok(marked);
    }
    if let TaskChange::ResultResponsibility { url, .. } = change
        && !task.result_unlanded(url)
        && !task.result_for(url).is_some()
        && !set.result_incoming(&task.id).contains(url)
    {
        return Err(TaskRefusal::Invalid { why: format!("task {} has no linked pull request {url}", task.id) });
    }
    if let TaskChange::ResultResponsibility { url, action: ants_proto::ResultAction::Handoff { task: target } } = change
    {
        if !task.has_result_owner() && !task.state.is_closed() {
            return Err(TaskRefusal::Invalid {
                why: format!("task {} needs a named owner before handing off {url}", task.id),
            });
        }
        handoff_target(set, target, url)?;
        let mut visited = BTreeSet::from([task.id.clone()]);
        let mut next = Some(target.clone());
        while let Some(current) = next {
            if !visited.insert(current.clone()) {
                return Err(TaskRefusal::Invalid { why: "result handoffs would form a cycle".to_owned() });
            }
            next = set.get(&current).and_then(|t| t.result_for(url)).and_then(|r| r.handoff.clone());
        }
    }
    if let TaskChange::ResultResponsibility { url, action: ants_proto::ResultAction::Resume } = change
        && task.result_for(url).and_then(|r| r.hold.as_ref()).is_none()
        && set.result_hold(&task.id, url).is_none()
        && !task.result_for(url).is_some_and(|r| r.resumed)
    {
        return Err(TaskRefusal::Invalid { why: "no result hold is set".to_owned() });
    }
    Ok(false)
}

fn handoff_required(id: &TaskId, url: &str) -> TaskRefusal {
    TaskRefusal::Invalid {
        why: format!(
            "task {id} is still live: record a handoff to a live task with a named owner and the same result {url} \
         (`ants task handoff {id} TARGET --pr URL`), explicitly abandon it, or keep the task live"
        ),
    }
}

fn handoff_target(set: &TaskSet, target: &TaskId, url: &str) -> Result<(), TaskRefusal> {
    let invalid = |why: String| TaskRefusal::Invalid { why };
    let task = set.get(target).ok_or_else(|| invalid(format!("handoff target {target} does not exist")))?;
    if !task.has_result_owner() || task.unlanded_result() != Some(url) {
        return Err(invalid(format!(
            "handoff target {target} must be live, have a named owner and link the same latest unlanded result {url}"
        )));
    }
    if task.result_for(url).is_some_and(|r| r.abandoned.is_some()) {
        return Err(invalid(format!("handoff target {target} explicitly abandoned {url}")));
    }
    Ok(())
}

/// Refuse an attempt `change` starts on `task` of `board` that may not start at `now`, or a stall of `task` with no
/// live attempt that the milestone policy refuses.
fn check_start(
    view: &View,
    board: &Board,
    task: &Task,
    change: &TaskChange,
    now: DateTime<Utc>,
) -> Result<(), TaskRefusal> {
    match change {
        TaskChange::AttemptStarted { focus_seq, .. } => {
            check_unpaused(board)?;
            check_channel(board, task, change)?;
            check_ready(&view.set, task, now)?;
            check_policy(view, task, *focus_seq)
        }
        TaskChange::Stalled { focus_seq, .. } if task.live_attempt().is_none() => check_policy(view, task, *focus_seq),
        _ => Ok(()),
    }
}

/// Refuse an attempt started on a task of `board` while the board is paused, as the keeper reads the board at each
/// request: a pause holds from the first request after its write, whether the daemon asking has heard of it or not.
fn check_unpaused(board: &Board) -> Result<(), TaskRefusal> {
    match &board.paused {
        None => Ok(()),
        Some(pause) => {
            Err(TaskRefusal::BoardPaused { board: board.prefix.clone(), by: pause.by.clone(), since: pause.at })
        }
    }
}

/// Refuse an attempt `change` starts on `task` on a new thread in a channel other than the one `board` names, as the
/// keeper reads the board at each request; a thread the task had already keeps its own channel, whatever `change`
/// says.
fn check_channel(board: &Board, task: &Task, change: &TaskChange) -> Result<(), TaskRefusal> {
    let TaskChange::AttemptStarted { ant, thread, channel: Some(channel), .. } = change else { return Ok(()) };
    let kept = task.thread_for(&Assignee::Ant { ant: ant.clone() }) == Some(thread);
    if kept || board.channel.as_ref() == Some(channel) {
        return Ok(());
    }
    let named = board.channel.as_ref().map_or_else(|| "no channel".to_owned(), |c| format!("channel {c}"));
    let why = format!("board {} names {named}, not {channel}, where a new thread of its tasks starts", board.prefix);
    Err(TaskRefusal::Invalid { why })
}

/// Refuse an attempt started on `task` while it is not ready at `now`: blocked, or waiting for a child.
fn check_ready(set: &TaskSet, task: &Task, now: DateTime<Utc>) -> Result<(), TaskRefusal> {
    let reasons = set.why(task, now);
    if reasons.is_empty() {
        return Ok(());
    }
    Err(TaskRefusal::NotReady { task: task.id.clone(), reasons })
}

/// Refuse an attempt started on `task`, or a stall of it with no live attempt, while the milestone policy of `view`
/// holds it, or when `focus_seq`, the policy's sequence of the queue entry it was taken from (None counting as 0), is
/// not the task's now ([`ants_proto::MilestonePolicy::policy_seq`]): the entry predates a record that could have
/// moved the task's rank or hold, so dispatch or the leads acted on an answer the policy no longer gives
/// (`docs/design/milestones.md` §4.2, §4.4). The append expecting the whole log's last message fences the check: a
/// record stored meanwhile fails the append, and the request is decided again on the log caught up.
fn check_policy(view: &View, task: &Task, focus_seq: Option<u64>) -> Result<(), TaskRefusal> {
    let policy = view.policy();
    if let ScheduleDecision::Held(hold) = policy.evaluate(task) {
        return Err(TaskRefusal::MilestoneHeld { task: task.id.clone(), board: task.id.board(), hold: Box::new(hold) });
    }
    if focus_seq.unwrap_or_default() != policy.policy_seq(task) {
        return Err(TaskRefusal::QueueStale { task: task.id.clone() });
    }
    Ok(())
}

/// The id of a new top-level task of `board` created for request `request`: the request's random bits in base 36,
/// [`SHORTEST_BASE`] digits, or more while the id is taken. Any keeper allots the same id to the same request on the
/// same log.
fn allot(view: &View, board: &BoardPrefix, request: &Uuid) -> Result<TaskId, TaskRefusal> {
    let base = base36(request.as_u64_pair().1);
    for len in SHORTEST_BASE..=base.len() {
        let id = TaskId::new(board, &base[..len]).map_err(|e| TaskRefusal::Invalid { why: e.to_string() })?;
        if !view.taken(&id) {
            return Ok(id);
        }
    }
    Err(TaskRefusal::Invalid { why: format!("no free id on board {board} for the request") })
}

/// Twelve base-36 digits of the last 62 bits of `bits`: those of a version 7 id are random.
fn base36(bits: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut bits = bits & ((1 << 62) - 1);
    let mut base = String::new();
    while base.len() < 12 {
        base.push(char::from(DIGITS[usize::try_from(bits % 36).expect("a digit")]));
        bits /= 36;
    }
    base
}

/// Answer the task changes of ants, humans and webhooks on `client`, in the queue group [`QUEUE`] of every process that does,
/// until the subscriptions end, writing the whole queue from the log first and every [`REPAIR`]: `ants keeper`, with
/// the credentials of [`Permissions::for_task_keeper`]. Each answer goes to the requester's
/// [`subject::taskadm_reply`] only, and a request on another's subject goes unanswered. Reads of the tasks of ants,
/// humans' CLIs and web devices ([`subject::taskread`] and kin) are answered in the same group, each on the reply
/// subject its credentials hear.
///
/// [`Permissions::for_task_keeper`]: ants_proto::Permissions::for_task_keeper
pub async fn serve(
    client: async_nats::Client,
    js: jetstream::Context,
    js_domain: Option<JsDomain>,
    admins: Option<AdminVerifier>,
) -> Result<()> {
    Box::pin(serve_awaiting_announcements(client, js, js_domain, admins, forge::ANNOUNCEMENT_GRACE)).await
}

/// [`serve`], with the forge events of a source that announced no account of its bus read after `grace` rather than the
/// two minutes: for a test not to wait them out.
pub async fn serve_awaiting_announcements(
    client: async_nats::Client,
    js: jetstream::Context,
    js_domain: Option<JsDomain>,
    admins: Option<AdminVerifier>,
    grace: std::time::Duration,
) -> Result<()> {
    let keeper = Keeper::open(&js, js_domain.as_ref()).await?.with_admins(admins);
    serve_keeper(client, &keeper, &js, js_domain.as_ref(), grace).await
}

/// Serve bus requests and forge notices with the same keeper the HTTP service uses for direct calls.
pub async fn serve_keeper(
    client: async_nats::Client,
    keeper: &Keeper,
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    grace: Duration,
) -> Result<()> {
    tokio::select! {
        result = Box::pin(serve_requests(&client, keeper)) => result,
        () = Box::pin(forge::serve(keeper, js, js_domain, grace)) => {
            unreachable!("forge notices run until the keeper stops")
        },
    }
}

async fn serve_requests(client: &async_nats::Client, keeper: &Keeper) -> Result<()> {
    let ants = relayed::queue_subscribe(client, subject::ALL_TASKADM_REQUESTS, QUEUE.to_owned());
    let humans = relayed::queue_subscribe(client, subject::ALL_HUMAN_TASKADM_REQUESTS, QUEUE.to_owned());
    let webhooks = relayed::queue_subscribe(client, subject::ALL_WEBHOOK_TASKADM_REQUESTS, QUEUE.to_owned());
    let mut requests = futures::stream::select_all([
        ants.await.context("subscribing to task changes")?,
        humans.await.context("subscribing to task changes")?,
        webhooks.await.context("subscribing to task changes")?,
    ]);
    let ant_reads = relayed::queue_subscribe(client, subject::ALL_TASKREAD_REQUESTS, QUEUE.to_owned());
    let human_reads = relayed::queue_subscribe(client, subject::ALL_HUMAN_TASKREAD_REQUESTS, QUEUE.to_owned());
    let web_reads = relayed::queue_subscribe(client, subject::ALL_WEB_TASKREAD_REQUESTS, QUEUE.to_owned());
    let mut reads = futures::stream::select_all([
        ant_reads.await.context("subscribing to task reads")?,
        human_reads.await.context("subscribing to task reads")?,
        web_reads.await.context("subscribing to task reads")?,
    ]);
    let answers = async {
        loop {
            tokio::select! {
                msg = requests.next() => {
                    let Some(msg) = msg else { break };
                    Box::pin(respond(client, keeper, msg)).await;
                }
                msg = reads.next() => {
                    let Some(msg) = msg else { break };
                    Box::pin(read::respond(client, keeper, msg)).await;
                }
            }
        }
        anyhow::bail!("the subscriptions to task changes and reads ended")
    };
    tokio::select! {
        result = answers => result,
        () = Box::pin(repairs(keeper, REPAIR)) => unreachable!("repairs end only when the keeper stops"),
    }
}

/// When `keeper` writes the queue again: at `next_repair`, or earlier as a task deferred to a time becomes ready.
async fn repair_at(keeper: &Keeper, next_repair: tokio::time::Instant, since: DateTime<Utc>) -> tokio::time::Instant {
    let Some(until) = keeper.next_undeferred_since(since).await else { return next_repair };
    let wait = (until - Utc::now()).to_std().unwrap_or_default();
    next_repair.min(tokio::time::Instant::now() + wait)
}

async fn repairs(keeper: &Keeper, every: Duration) {
    let mut next_repair = tokio::time::Instant::now();
    let mut since = Utc::now();
    loop {
        let wake = repair_at(keeper, next_repair, since).await;
        tokio::select! {
            () = tokio::time::sleep_until(wake) => {}
            () = keeper.repair_wake.notified() => { continue; }
        }
        since = Utc::now();
        repair(keeper).await;
        let now = tokio::time::Instant::now();
        if now >= next_repair {
            next_repair = now + every;
        }
    }
}

/// Write the whole queue of `keeper` from the log, telling what it wrote or why it could not.
async fn repair(keeper: &Keeper) {
    match keeper.repair().await {
        Ok(0) => {}
        Ok(written) => tracing::info!(written, "wrote what is due from the task log"),
        Err(e) => tracing::warn!(error = format!("{e:#}"), "writing what is due from the task log"),
    }
    #[cfg(test)]
    keeper.repair_finished.notify_waiters();
}

async fn respond(client: &async_nats::Client, keeper: &Keeper, msg: async_nats::Message) {
    if relayed::heard_relayed(&msg) {
        tracing::warn!(subject = %msg.subject, "dropping a task change a stream relayed");
        return;
    }
    let request = serde_json::from_slice::<TaskRequest>(&msg.payload)
        .map_err(|e| e.to_string())
        .and_then(|r| r.check_subject(&msg.subject).map(|()| r).map_err(|e| e.to_string()));
    let request = match request {
        Ok(request) => request,
        Err(error) => {
            tracing::warn!(subject = %msg.subject, error, "dropping a task change");
            #[cfg(test)]
            keeper.invalid_request.notify_waiters();
            return;
        }
    };
    let outcome = match keeper.answer(&request).await {
        Ok(outcome) => outcome,
        Err(e) => {
            // No answer: the requester repeats the request, and a later one may get through.
            tracing::warn!(by = %request.by, error = format!("{e:#}"), "changing a task");
            return;
        }
    };
    match &outcome {
        TaskOutcome::Applied { task, last } => tracing::info!(by = %request.by, %task, last, "changed a task"),
        TaskOutcome::Changed { task } => tracing::info!(by = %request.by, %task, "a task changed meanwhile"),
        TaskOutcome::Refused { refusal } => tracing::info!(by = %request.by, %refusal, "refusing a task-admin request"),
        _ => {}
    }
    let reply = TaskReply { request_id: request.id, by: request.by, outcome };
    let payload = serde_json::to_vec(&reply).expect("an answer");
    if let Err(e) = client.publish(reply.subject(), payload.into()).await {
        tracing::warn!(error = %e, "answering a task change");
    }
}

/// Make `request` on `client`, as its requester, repeating it every [`TASKADM_REPEAT`]: the answer, None when
/// nothing answered within [`TASKADM_WAIT`].
pub async fn request(client: &async_nats::Client, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
    request_within(client, request, TASKADM_WAIT).await
}

/// Make `request` as [`request`] does, waiting at most `wait`.
pub async fn request_within(
    client: &async_nats::Client,
    request: &TaskRequest,
    wait: Duration,
) -> Result<Option<TaskOutcome>> {
    let mut replies =
        relayed::subscribe(client, request.reply_subject()).await.context("subscribing to the answers")?;
    let payload = serde_json::to_vec(request)?;
    let deadline = tokio::time::Instant::now() + wait;
    while tokio::time::Instant::now() < deadline {
        client.publish(request.subject(), payload.clone().into()).await.context("asking to change a task")?;
        let next = (tokio::time::Instant::now() + TASKADM_REPEAT).min(deadline);
        while let Ok(msg) = tokio::time::timeout_at(next, replies.next()).await {
            let msg = msg.context("the answers ended")?;
            match serde_json::from_slice::<TaskReply>(&msg.payload) {
                Ok(reply) if reply.request_id == request.id && reply.check_subject(&msg.subject).is_ok() => {
                    return Ok(Some(reply.outcome));
                }
                Ok(_) => tracing::debug!("ignoring an answer to another task change"),
                Err(e) => tracing::warn!(error = %e, "ignoring a malformed task change answer"),
            }
        }
    }
    Ok(None)
}

/// Where an ant's daemon, or the CLI, asks for a change of the tasks: of `ants keeper` on its connection, or of a
/// keeper of its own, which checks as the keeper does, as a daemon without credentials does.
#[derive(Clone)]
pub struct Asker {
    client: async_nats::Client,
    local: Option<Arc<Keeper>>,
}

impl Asker {
    /// Asking `ants keeper` on `client`: credentials write nothing of the task log.
    pub fn keeper(client: async_nats::Client) -> Self {
        Self { client, local: None }
    }

    /// Keeping the log of `js` itself, for a connection without credentials, which may write it: the queue is written
    /// from the log first, then every [`REPAIR`] and as a deferred task's time comes, as `ants keeper` writes it, by a task of the runtime that ends with the
    /// last clone of the asker, each best effort.
    pub async fn local(
        client: async_nats::Client,
        js: &jetstream::Context,
        js_domain: Option<&JsDomain>,
    ) -> Result<Self> {
        Self::local_every(client, js, js_domain, REPAIR).await
    }

    /// [`Asker::local`], writing the queue every `every`.
    pub(crate) async fn local_every(
        client: async_nats::Client,
        js: &jetstream::Context,
        js_domain: Option<&JsDomain>,
        every: Duration,
    ) -> Result<Self> {
        let keeper = Arc::new(Keeper::open(js, js_domain).await?);
        repair(&keeper).await;
        let kept = Arc::downgrade(&keeper);
        tokio::spawn(async move {
            let mut next_repair = tokio::time::Instant::now() + every;
            let mut since = Utc::now();
            loop {
                let wake = match kept.upgrade() {
                    Some(keeper) => repair_at(&keeper, next_repair, since).await,
                    None => break,
                };
                let Some(keeper) = kept.upgrade() else { break };
                tokio::select! {
                    () = tokio::time::sleep_until(wake) => {}
                    () = keeper.repair_wake.notified() => { continue; }
                }
                let Some(keeper) = kept.upgrade() else { break };
                since = Utc::now();
                repair(&keeper).await;
                let now = tokio::time::Instant::now();
                if now >= next_repair {
                    next_repair = now + every;
                }
            }
        });
        Ok(Self { client, local: Some(keeper) })
    }

    /// The answer to `request`, None when no keeper answered within [`TASKADM_WAIT`].
    pub async fn ask(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
        match &self.local {
            Some(keeper) => Ok(Some(keeper.answer(request).await?)),
            None => self::request(&self.client, request).await,
        }
    }

    /// The answer to the read `request`, None when no keeper answered before it expired.
    pub async fn read(&self, request: &TaskReadRequest) -> Result<Option<TaskReadOutcome>> {
        match &self.local {
            Some(keeper) => keeper.answer_read(request).await,
            None => self::read_request(&self.client, request).await,
        }
    }
}

/// A read of `op` by ant `by`, expiring [`TASKREAD_WAIT`] from now, as the shared client's reads expire.
pub fn read_of(by: &UserId, op: TaskReadOp) -> TaskReadRequest {
    let requested_at = Utc::now();
    TaskReadRequest {
        id: Uuid::now_v7(),
        by: by.clone(),
        route: TaskReadRoute::Ant,
        op,
        requested_at,
        expires_at: requested_at + chrono::TimeDelta::from_std(TASKREAD_WAIT).expect("a short duration"),
    }
}

/// Make the read `request` on `client`, as its reader: the answer echoing its id on its reply subject, None when none
/// came before it expired.
async fn read_request(client: &async_nats::Client, request: &TaskReadRequest) -> Result<Option<TaskReadOutcome>> {
    let mut replies =
        relayed::subscribe(client, request.reply_subject()).await.context("subscribing to the answers")?;
    let payload = serde_json::to_vec(request)?;
    client.publish(request.subject(), payload.into()).await.context("asking to read the tasks")?;
    let wait = (request.expires_at - Utc::now()).to_std().unwrap_or_default();
    let deadline = tokio::time::Instant::now() + wait;
    while let Ok(msg) = tokio::time::timeout_at(deadline, replies.next()).await {
        let msg = msg.context("the answers ended")?;
        match serde_json::from_slice::<TaskReadReply>(&msg.payload) {
            Ok(reply) if reply.request_id == request.id && reply.check_subject(&msg.subject).is_ok() => {
                return Ok(Some(reply.outcome));
            }
            Ok(_) => tracing::debug!("ignoring an answer to another task read"),
            Err(e) => tracing::warn!(error = %e, "ignoring a malformed task read answer"),
        }
    }
    Ok(None)
}

/// The one way a daemon's task tools and dispatcher ask for changes, shared by both: of `ants keeper` with credentials,
/// else of one keeper of the daemon's own ([`Asker::local`]), opened at the first change either asks, so an idle
/// daemon keeps none; clones share it.
#[derive(Clone)]
pub struct Keeping(Way);

#[derive(Clone)]
enum Way {
    Keeper(Asker),
    Local(Arc<LocalKeeping>),
}

/// A keeper of the daemon's own, opened at the first change asked.
struct LocalKeeping {
    client: async_nats::Client,
    js: jetstream::Context,
    js_domain: Option<JsDomain>,
    asker: tokio::sync::OnceCell<Asker>,
    #[cfg(test)]
    faults: std::sync::Mutex<std::collections::VecDeque<tests::Fault>>,
    #[cfg(test)]
    start_gate: std::sync::Mutex<Option<tests::Gate>>,
}

impl Keeping {
    /// Asking `ants keeper` on `client`.
    pub fn keeper(client: async_nats::Client) -> Self {
        Self(Way::Keeper(Asker::keeper(client)))
    }

    /// Keeping the log of `js` itself, as a daemon without credentials does, from the first change asked.
    pub fn local(client: async_nats::Client, js: jetstream::Context, js_domain: Option<JsDomain>) -> Self {
        let asker = tokio::sync::OnceCell::new();
        Self(Way::Local(Arc::new(LocalKeeping {
            client,
            js,
            js_domain,
            asker,
            #[cfg(test)]
            faults: std::sync::Mutex::default(),
            #[cfg(test)]
            start_gate: std::sync::Mutex::default(),
        })))
    }

    /// The keeper's answer to `request`, None when none answered within [`TASKADM_WAIT`].
    pub async fn ask(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
        #[cfg(test)]
        if let Way::Local(local) = &self.0 {
            if matches!(&request.op, TaskOp::Change { change: TaskChange::AttemptStarted { .. }, .. }) {
                let gate = local.start_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    self.asker().await?;
                    gate.entered.notify_one();
                    gate.release.acquire().await.unwrap().forget();
                }
            }
            let fault = local.faults.lock().unwrap().pop_front();
            if let Some(fault) = fault {
                return fault.ask(self.asker().await?, request).await;
            }
        }
        self.asker().await?.ask(request).await
    }

    #[cfg(test)]
    pub(crate) fn gate_starts(&self, gate: tests::Gate) {
        let Way::Local(local) = &self.0 else { panic!("a start gate is for a local keeper") };
        *local.start_gate.lock().unwrap() = Some(gate);
    }

    /// Hold an interruption at the local keeper's commit, after its change was checked.
    #[cfg(test)]
    pub(crate) async fn gate_interruptions(&self, gate: tests::Gate) {
        let Some(keeper) = &self.asker().await.unwrap().local else {
            panic!("an interruption gate is for a local keeper")
        };
        *keeper.interrupted_gate.lock().unwrap() = Some(gate);
    }

    /// Make the next asks of a local keeping go as `faults` say, one each, in order.
    #[cfg(test)]
    pub(crate) fn fail_next(&self, faults: impl IntoIterator<Item = tests::Fault>) {
        let Way::Local(local) = &self.0 else { panic!("faults are for a local keeping") };
        local.faults.lock().unwrap().extend(faults);
    }

    async fn asker(&self) -> Result<&Asker> {
        Ok(match &self.0 {
            Way::Keeper(asker) => asker,
            Way::Local(local) => {
                let LocalKeeping { client, js, js_domain, asker, .. } = &**local;
                asker.get_or_try_init(|| Asker::local(client.clone(), js, js_domain.as_ref())).await?
            }
        })
    }

    /// The keeper's answer to the read `request`, None when none answered before it expired.
    pub async fn read(&self, request: &TaskReadRequest) -> Result<Option<TaskReadOutcome>> {
        self.asker().await?.read(request).await
    }

    /// Whether the local keeper is open: false asking `ants keeper`, or before the first change asked.
    pub fn is_open(&self) -> bool {
        matches!(&self.0, Way::Local(local) if local.asker.initialized())
    }

    pub(crate) fn is_local(&self) -> bool {
        matches!(&self.0, Way::Local(_))
    }
}

#[cfg(test)]
pub(crate) mod tests;
