//! The leads' loop for one ant. While its ant leads a team, changes to the task log, queue and colony prompt a
//! fresh read alongside periodic reconciliation. The loop plans ([`super::plan`]), asks the keeper for stalls, wakes
//! its ant with the digest and sends the notices to humans. An ant that leads no team reads only the directory.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ants_proto::{
    Board, BoardPrefix, COLONY_BUCKET, ColonyEntry, Envelope, JsDomain, Requester, TASK_QUEUE_BUCKET, TASKS_BUCKET,
    TaskChange, TaskDue, TaskOp, TaskOutcome, TaskRequest, TeamDirectory, UserId, Uuid, subject,
};
use anyhow::Context as _;
use async_nats::jetstream::{self, kv};
use futures::StreamExt as _;
use tokio::time::Instant;

use super::{Clocks, Concern, Item, Key, Look, Plan, Watched, chain, digest_thread, plan};
use crate::provider::wake::OwnWakes;
use crate::records::direct_kv::DirectKv;
use crate::tasks::Stores;
use crate::tasks::keeper::Keeping;
use ants_client::blockers::FocusPolicy;
use ants_proto::{ReviewBlocker, ReviewBlockerStatus, TaskSet};

/// The most notice ids remembered as sent, past which the memory starts again: the stream's duplicate window then
/// keeps a notice sent again once.
const SENT_KEPT: usize = 512;
const DEBOUNCE: Duration = Duration::from_secs(2);
const QUEUE_READS_AT_ONCE: usize = 8;
const DIGEST_WAKE_WRITES: usize = 8;

/// The leads' loop of one ant, as its daemon serves it.
pub struct Leads<'a> {
    pub me: &'a UserId,
    /// The connection the notices to humans are published on.
    pub js: &'a jetstream::Context,
    pub domain: Option<&'a JsDomain>,
    pub stores: Stores,
    /// How stalls are asked of the keeper, shared with the task tools.
    pub keeping: Keeping,
    pub wakes: OwnWakes,
    pub clocks: Clocks,
    /// The ant's `escalate_after`.
    pub escalate_after: Option<Duration>,
    /// How often it looks ([`super::TICK`]).
    pub tick: Duration,
}

/// What the loop keeps between two looks: what it told.
#[derive(Default)]
struct Memory {
    /// What was told and still waits, was taken up, or remains unconfirmed.
    told: BTreeSet<Key>,
    /// The wake id of the last digest sent, which the next replaces while unread.
    digest: Option<(String, BTreeSet<Key>)>,
    /// The last digest whose overdue wakes were durably recorded.
    recorded: Option<String>,
    /// The last published missing-review evidence, independent of elapsed time.
    review_changes: BTreeMap<Key, String>,
    /// The notices to humans sent.
    sent: BTreeSet<Uuid>,
    restored: bool,
    verified: BTreeSet<Key>,
    pending: BTreeMap<Key, ants_proto::ReviewBlockerDigest>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ReviewWake {
    id: String,
    reviews: Vec<(ants_proto::TaskId, String, String)>,
}

#[derive(Default)]
struct QueueSnapshot {
    entries: Vec<TaskDue>,
    failed_holders: BTreeSet<UserId>,
}

struct WorkSnapshot {
    boards: Vec<Watched>,
    unreadable: BTreeSet<BoardPrefix>,
    queue: QueueSnapshot,
    policy: Option<FocusPolicy>,
    focus_tasks: Option<TaskSet>,
    reviews: Option<Vec<ReviewBlocker>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    Colony,
    Work,
    Disconnected,
}

struct Watches {
    tasks: kv::Watch,
    queue: kv::Watch,
    colony: kv::Watch,
}

impl Watches {
    async fn open(js: &jetstream::Context) -> anyhow::Result<Self> {
        let (tasks, queue, colony) =
            tokio::try_join!(watch(js, TASKS_BUCKET), watch(js, TASK_QUEUE_BUCKET), watch(js, COLONY_BUCKET))?;
        Ok(Self { tasks, queue, colony })
    }

    async fn next(&mut self) -> Change {
        let (kind, change) = tokio::select! {
            change = self.tasks.next() => (Change::Work, change),
            change = self.queue.next() => (Change::Work, change),
            change = self.colony.next() => (Change::Colony, change),
        };
        if matches!(change, Some(Ok(_))) { kind } else { Change::Disconnected }
    }

    /// Coalesce updates into one pass, even if updates keep arriving.
    async fn wait(&mut self, reconcile: Instant, debounce: Duration) -> Change {
        let mut pending = tokio::select! {
            () = tokio::time::sleep_until(reconcile) => return Change::Work,
            change = self.next() => change,
        };
        let deadline = (Instant::now() + debounce).min(reconcile);
        while pending != Change::Disconnected {
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline) => break,
                change = self.next() => pending = pending.max(change),
            }
        }
        if pending != Change::Disconnected && Instant::now() >= reconcile { Change::Work } else { pending }
    }
}

#[expect(clippy::disallowed_methods, reason = "a wake signal only, with values read separately by direct gets")]
async fn watch(js: &jetstream::Context, bucket: &str) -> anyhow::Result<kv::Watch> {
    let store = js.get_key_value(bucket).await.with_context(|| format!("opening {bucket}"))?;
    store.watch(">").await.with_context(|| format!("watching {bucket}"))
}

impl Leads<'_> {
    /// Look on watch signals and once per tick even when the stores are quiet.
    pub async fn run(&self) {
        let mut memory = Memory::default();
        let mut watches = None;
        let mut cached = None;
        let mut refresh = Change::Work;
        let mut reconcile = Instant::now();
        loop {
            let Some(directory) = crate::teams::read_quickly(&self.stores.teams).await else {
                watches = None;
                cached = None;
                tokio::time::sleep(self.tick).await;
                continue;
            };
            if !directory.teams.iter().any(|t| t.lead.as_ref() == Some(self.me)) {
                watches = None;
                cached = None;
                tokio::time::sleep(self.tick).await;
                continue;
            }
            if watches.is_none() {
                watches = Box::pin(Watches::open(self.js))
                    .await
                    .inspect_err(|e| {
                        tracing::debug!(error = format!("{e:#}"), "opening the leads' watches");
                    })
                    .ok();
            }
            let boards = Self::boards(&self.stores, self.me, &directory).await;
            let periodic = Instant::now() >= reconcile;
            if let Some(boards) = boards {
                let refresh_work = refresh != Change::Colony
                    || periodic
                    || cached.as_ref().is_none_or(|(previous, seen, _)| *previous != directory || *seen != boards);
                if refresh_work {
                    let snapshot = self.read_work(&directory, &boards).await;
                    cached = Some((directory.clone(), boards, snapshot));
                }
                if let Some((_, _, snapshot)) = &cached
                    && !snapshot.boards.is_empty()
                    && let Some(mut plan) = self.look(&directory, snapshot).await
                {
                    if !refresh_work {
                        plan.stalls.clear();
                    }
                    self.act(plan, &mut memory).await;
                }
            } else {
                cached = None;
            }
            if periodic {
                reconcile = Instant::now() + self.tick;
            }
            if let Some(following) = &mut watches {
                refresh = following.wait(reconcile, DEBOUNCE).await;
                if refresh == Change::Disconnected {
                    watches = None;
                }
            } else {
                tokio::time::sleep(self.tick).await;
                refresh = Change::Work;
            }
        }
    }

    /// Board ownership can change independently of the task and queue streams.
    async fn boards(stores: &Stores, me: &UserId, directory: &TeamDirectory) -> Option<Vec<Board>> {
        match stores.boards().await {
            Ok(boards) => Some(boards.into_iter().filter(|b| chain(directory, &b.team).contains(me)).collect()),
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading the boards for the leads' clocks");
                None
            }
        }
    }

    async fn read_work(&self, directory: &TeamDirectory, boards: &[Board]) -> WorkSnapshot {
        let mut watched = Vec::new();
        let mut unreadable_boards = BTreeSet::new();
        for board in boards {
            match self.stores.board_tasks(&board.prefix).await {
                Ok(tasks) if tasks.unreadable.is_empty() => {
                    watched.push(Watched { board: board.clone(), tasks: tasks.tasks });
                }
                result => {
                    let error = match result {
                        Ok(tasks) => format!("{} unreadable task records", tasks.unreadable.len()),
                        Err(e) => format!("{e:#}"),
                    };
                    tracing::debug!(board = %board.prefix, error, "reading a board's tasks");
                    unreadable_boards.insert(board.prefix.clone());
                }
            }
        }
        let queue = self.entries(directory, &watched).await;
        let policy = crate::tasks::blockers::policy(&self.stores)
            .await
            .inspect_err(|e| {
                tracing::debug!(error = e, "reading milestones and focus for the leads' digest");
            })
            .ok();
        let focus_tasks = if policy.as_ref().is_some_and(|p| !p.focus.boards.is_empty()) {
            crate::tasks::blockers::all_tasks(&self.stores)
                .await
                .inspect_err(|e| {
                    tracing::debug!(error = e, "reading all tasks for the leads' focus holds");
                })
                .ok()
        } else {
            policy.as_ref().map(|_| TaskSet::default())
        };
        let reviews = if unreadable_boards.is_empty()
            && !watched.iter().any(|board| {
                board
                    .tasks
                    .iter()
                    .any(|stored| !stored.task.state.is_closed() && stored.task.unlanded_result().is_some())
            }) {
            Some(Vec::new())
        } else {
            crate::tasks::blockers::reviews(&self.keeping, self.me, None, None)
                .await
                .inspect_err(|e| tracing::debug!(error = format!("{e:#}"), "reading the keeper's missing reviews"))
                .ok()
        };
        WorkSnapshot { boards: watched, unreadable: unreadable_boards, queue, policy, focus_tasks, reviews }
    }

    /// Read colony evidence after the queue to keep it adjacent to the server clock.
    async fn look(&self, directory: &TeamDirectory, snapshot: &WorkSnapshot) -> Option<Plan> {
        let sampled = Instant::now();
        let colony = self.colony().await;
        let now = match crate::bus::server_now(self.js, &subject::kv_stream(TASKS_BUCKET)).await {
            Ok(now) => now,
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading the server clock for the leads");
                return None;
            }
        };
        let colony = colony
            .inspect_err(|e| {
                tracing::debug!(error = format!("{e:#}"), "reading the colony for the leads' clocks");
            })
            .ok()
            .filter(|_| sampled.elapsed() < ants_client::teams::STALE_AFTER);
        let look = Look {
            me: self.me,
            directory,
            boards: &snapshot.boards,
            unreadable_boards: &snapshot.unreadable,
            entries: &snapshot.queue.entries,
            failed_holders: &snapshot.queue.failed_holders,
            colony: colony.as_deref(),
            policy: snapshot.policy.as_ref(),
            focus_tasks: snapshot.focus_tasks.as_ref(),
            clocks: &self.clocks,
            escalate_after: self.escalate_after,
            now,
        };
        let mut plan = plan(&look);
        self.review_digest(directory, snapshot, &mut plan);
        let boards: Vec<_> = snapshot.boards.iter().map(|w| w.board.clone()).collect();
        let tasks = snapshot.boards.iter().flat_map(|w| w.tasks.iter().map(|s| s.task.clone()));
        let set = ants_proto::TaskSet::new(tasks);
        let urls = crate::tasks::blockers::result_urls(&set);
        let forge = crate::tasks::blockers::stacks(&self.keeping, self.me, urls).await;
        let sources = ants_client::blockers::Sources {
            boards: &boards,
            set: &set,
            unreadable_boards: &[],
            histories: &Default::default(),
            directory: Some(directory),
            colony: colony.as_deref(),
            queue: &[],
            failed_holders: &BTreeSet::new(),
            policy: None,
            policy_error: None,
            forge,
            reviews: None,
            now,
            clock: ants_client::blockers::Clock::Server,
        };
        let found = ants_client::blockers::derive(&sources);
        result_digest(&mut plan, found, &set, &boards, directory, self.me);
        Some(plan)
    }

    fn review_digest(&self, directory: &TeamDirectory, snapshot: &WorkSnapshot, plan: &mut Plan) {
        if snapshot.reviews.is_none() {
            for watched in &snapshot.boards {
                for stored in &watched.tasks {
                    plan.unconfirmed.insert((Concern::MissingReview, stored.task.id.clone()));
                }
            }
        }
        if let Some(reviews) = &snapshot.reviews {
            for review in reviews {
                let Some(watched) = snapshot.boards.iter().find(|watched| watched.board.prefix == review.task.board())
                else {
                    continue;
                };
                let Some(stored) = watched.tasks.iter().find(|stored| stored.task.id == review.task) else { continue };
                if stored.task.state.is_closed() {
                    continue;
                }
                let owner = stored.task.assignee.as_ref().map_or_else(
                    || format!("owner {}, team {}", watched.board.owner, watched.board.team),
                    |assignee| {
                        format!("owner {}, team {}, assignee {assignee}", watched.board.owner, watched.board.team)
                    },
                );
                if review.status != ReviewBlockerStatus::Gap {
                    if matches!(review.status, ReviewBlockerStatus::Held | ReviewBlockerStatus::Unknown) {
                        if review.status == ReviewBlockerStatus::Unknown {
                            plan.unconfirmed.insert((Concern::MissingReview, review.task.clone()));
                        }
                        let status = if review.status == ReviewBlockerStatus::Held { "held" } else { "unknown" };
                        plan.digest.notes.push(format!(
                            "{} ({owner}): missing review {status}: {} at {}: {}",
                            review.task,
                            review.pull_request,
                            review.head.as_deref().unwrap_or("unknown head"),
                            review.cause
                        ));
                    }
                    continue;
                }
                let mine = chain(directory, &watched.board.team).iter().position(|lead| lead == self.me);
                let tier = if review.cause_code == "reviewer_unavailable" {
                    super::reviewer_tier(review.verified_nanos, self.escalation_nanos())
                } else {
                    super::review_tier(review.verified_nanos, self.escalation_nanos())
                };
                if mine.is_none_or(|mine| tier < mine) {
                    continue;
                }
                let line = format!(
                    "{} ({owner}): {} at {} for {}s: {}. Next: {}",
                    review.task,
                    review.pull_request,
                    review.head.as_deref().unwrap_or("unknown head"),
                    review.verified_nanos / 1_000_000_000,
                    review.cause,
                    review.next_safe_action
                );
                let Some(episode) = &review.episode else { continue };
                plan.digest.items.push(super::Item {
                    concern: Concern::MissingReview,
                    task: review.task.clone(),
                    priority: stored.task.priority,
                    episode: Some(episode.clone()),
                    change: Some(format!("{}:{}:{}", review.cause_code, review.cause, review.next_safe_action)),
                    line,
                });
            }
        }
    }

    fn escalation_nanos(&self) -> Option<u64> {
        self.escalate_after.map(|after| u64::try_from(after.as_nanos()).unwrap_or(u64::MAX))
    }

    /// Read the colony as one snapshot. A malformed entry cannot be used to declare its ant offline.
    async fn colony(&self) -> anyhow::Result<Vec<ColonyEntry>> {
        let kv = DirectKv::whole(self.js, self.domain, COLONY_BUCKET).await?;
        kv.lasts(">")
            .await?
            .messages
            .into_iter()
            .filter_map(|msg| msg.value.map(|value| (msg.key, value)))
            .map(|(key, value)| {
                crate::colony::entry_in(&key, &value).with_context(|| format!("unreadable colony entry {key}"))
            })
            .collect()
    }
}

pub(super) fn result_digest(
    plan: &mut Plan,
    found: ants_client::blockers::Blockers,
    set: &ants_proto::TaskSet,
    boards: &[ants_proto::Board],
    directory: &TeamDirectory,
    me: &UserId,
) {
    let urls = set.result_urls();
    for blocker in found.blockers.into_iter().filter(|b| b.kind == ants_client::blockers::BlockerKind::ResultStack) {
        if blocker.owner.lead.as_ref() != Some(me) {
            continue;
        }
        let Some(task) = set.get(&blocker.task.task) else { continue };
        plan.digest.items.push(super::Item {
            concern: super::Concern::ResultStack,
            task: task.id.clone(),
            priority: task.priority,
            episode: Some(blocker.incident_id),
            change: None,
            line: format!("{}: {}. Next: {}", task.id, blocker.cause, blocker.next_safe_action),
        });
    }
    for unknown in
        found.unknown_detectors.into_iter().filter(|u| u.kind == ants_client::blockers::BlockerKind::ResultStack)
    {
        if let Some(task) = set.tasks().find(|t| {
            urls.iter().any(|url| t.result_unlanded(url) || t.result_for(url).is_some() && !t.result_landed(url))
                && boards
                    .iter()
                    .find(|b| b.prefix == t.id.board())
                    .is_some_and(|b| directory.lead_of(&b.team).ok() == Some(me))
        }) {
            plan.digest.items.push(super::Item {
                concern: super::Concern::ResultUnknown,
                task: task.id.clone(),
                priority: task.priority,
                episode: Some("result_stack_evidence".to_owned()),
                change: None,
                line: unknown.detail,
            });
            break;
        }
    }
}

impl Leads<'_> {
    /// Read each holder once. Capacity and idleness use the holder's entries across all boards.
    async fn entries(&self, directory: &TeamDirectory, watched: &[Watched]) -> QueueSnapshot {
        let mut holders = BTreeSet::new();
        let mut teams = BTreeSet::new();
        for w in watched {
            teams.insert(w.board.team.clone());
            for stored in w.tasks.iter().filter(|s| !s.task.state.is_closed()) {
                match &stored.task.assignee {
                    Some(ants_proto::Assignee::Team { team }) => {
                        teams.insert(team.clone());
                    }
                    Some(holder) => {
                        holders.insert(holder.user().clone());
                    }
                    None => {}
                }
                holders.extend(stored.task.live_attempt().map(|a| a.ant.clone()));
            }
        }
        for team in teams {
            holders.extend(directory.ants_under(&team));
            holders.insert(team);
        }
        let mut snapshot = QueueSnapshot::default();
        let mut reads = futures::stream::iter(holders)
            .map(|holder| async move {
                let due = crate::tasks::read_again("a holder's queue", || self.stores.due_checked(&holder)).await;
                (holder, due)
            })
            .buffer_unordered(QUEUE_READS_AT_ONCE);
        while let Some((holder, due)) = reads.next().await {
            match due {
                Ok(due) => snapshot.entries.extend(due),
                Err(e) => {
                    tracing::debug!(%holder, error = format!("{e:#}"), "reading the queue for the leads' clocks");
                    snapshot.failed_holders.insert(holder);
                }
            }
        }
        snapshot.entries.sort_by_key(TaskDue::key);
        snapshot.entries.dedup_by(|a, b| a.key() == b.key());
        snapshot
    }

    async fn act(&self, mut plan: Plan, memory: &mut Memory) {
        for stall in std::mem::take(&mut plan.stalls) {
            let what = if stall.recover {
                "moving a task back to the pool past its clock"
            } else {
                "stalling a task past its clock"
            };
            let change = if stall.recover {
                TaskChange::Recovered { reason: stall.reason }
            } else {
                TaskChange::Stalled { reason: stall.reason, focus_seq: stall.focus_seq }
            };
            let op = TaskOp::Change { task: stall.task.clone(), change };
            let request =
                TaskRequest { last: Some(stall.last), ..TaskRequest::new(&Requester::Ant(self.me.clone()), op) };
            match self.keeping.ask(&request).await {
                Ok(Some(TaskOutcome::Applied { .. })) => {
                    tracing::info!(task = %stall.task, recover = stall.recover, "{what}");
                }
                Ok(Some(TaskOutcome::Changed { .. }) | None) => {}
                Ok(Some(TaskOutcome::Refused { refusal })) => {
                    tracing::debug!(task = %stall.task, %refusal, "{what}");
                }
                Ok(Some(_)) => tracing::warn!(task = %stall.task, "unexpected blocker ledger answer to a stall"),
                Err(e) => {
                    tracing::warn!(task = %stall.task, error = format!("{e:#}"), "{what}");
                }
            }
        }
        if !plan.boards.is_empty() && !memory.restored && !self.restore_reviews(&plan, memory).await {
            self.notices(plan.tells, memory).await;
            return;
        }
        self.digest(&plan, memory).await;
        self.notices(plan.tells, memory).await;
    }

    async fn digest(&self, plan: &Plan, memory: &mut Memory) {
        let unconfirmed = |(concern, task, _): &Key| {
            plan.unreadable_boards.contains(&task.board())
                || plan.unconfirmed.contains(&(*concern, task.clone()))
                || (*concern == Concern::FocusHold && plan.focus_unconfirmed)
        };
        let listed = plan.digest.keys();
        memory.told.retain(|key| listed.contains(key) || unconfirmed(key) || plan.queued_wakes.contains(key));
        memory.review_changes.retain(|key, _| listed.contains(key) || unconfirmed(key));
        memory.verified.retain(|key| listed.contains(key) || unconfirmed(key));
        memory.pending.retain(|key, _| listed.contains(key) || unconfirmed(key));
        if let Err(e) = self.forget_unread_wakes(memory, &BTreeSet::new()).await {
            tracing::warn!(error = %e, "reading a withdrawn lead digest");
            return;
        }
        if let Err(e) = self.restore_overdue_wakes(&listed, memory).await {
            tracing::warn!(error = format!("{e:#}"), "reading the digests that named overdue wakes");
            return;
        }
        let has_new = !listed.is_subset(&memory.told);
        let expected = match digest_id(&plan.digest, self.me, &self.wakes).await {
            Ok(id) => id,
            Err(e) => {
                tracing::warn!(error = %e, "reading withdrawn overdue-wake digests");
                return;
            }
        };
        if !self.review_alerts(&plan.digest.items, memory, false, Some(&expected)).await {
            return;
        }
        let has_new = has_new && !listed.is_subset(&memory.told);
        if memory.digest.as_ref().is_some_and(|(id, _)| *id == expected) {
            if memory.recorded.as_ref() != Some(&expected)
                && let Err(e) = self.remember_digest_wakes(&expected, &listed).await
            {
                tracing::warn!(error = format!("{e:#}"), "recording the digests that named overdue wakes");
            } else if memory.recorded.as_ref() != Some(&expected) {
                memory.recorded = Some(expected.clone());
            }
            let retries = plan
                .digest
                .items
                .iter()
                .filter(|item| {
                    let key = (item.concern, item.task.clone(), item.episode.clone());
                    memory.pending.contains_key(&key)
                })
                .cloned()
                .collect::<Vec<_>>();
            if !retries.is_empty() {
                self.review_alerts(&retries, memory, true, Some(&expected)).await;
            }
        }
        let (changes, updated) = digest_changes(&plan.digest, memory, &listed);
        let cleared = memory.digest.as_ref().is_some_and(|(_, previous)| {
            previous.iter().any(|key| {
                matches!(key.0, Concern::FocusHold | Concern::MissingReview)
                    && !listed.contains(key)
                    && !unconfirmed(key)
            })
        });
        let replaceable = memory
            .digest
            .as_ref()
            .is_none_or(|(_, previous)| previous.iter().all(|key| !memory.told.contains(key) || !unconfirmed(key)));
        let cleared_told_wakes = cleared
            && !listed.is_empty()
            && listed.iter().all(|key| key.0 == Concern::OverdueWake && memory.told.contains(key))
            && plan.digest.notes.is_empty()
            && match self.overdue_wakes_taken(&listed).await {
                Ok(taken) => taken,
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "reading the taken-up wakes in a cleared lead digest");
                    return;
                }
            };
        if cleared && (listed.is_empty() || cleared_told_wakes) && replaceable {
            self.clear_digest(plan, memory, listed).await;
        } else if (has_new || updated || cleared) && self.wakes.has_room() && replaceable {
            let id = expected;
            let text = plan.digest.text();
            let replacing = memory.digest.as_ref().map(|(id, _)| id.as_str());
            match self.wakes.wake_replacing_outcome(&id, digest_thread(self.me), &text, replacing).await {
                Ok(_) => self.digest_sent(plan, memory, &id, listed, changes, cleared).await,
                Err(e) => {
                    tracing::warn!(error = %e, "waking a lead with the task boards' digest");
                    if let Err(e) = self.forget_unread_wakes(memory, &BTreeSet::new()).await {
                        tracing::warn!(error = %e, "reading a lead digest after a failed replacement");
                    }
                }
            }
        }
    }

    async fn digest_sent(
        &self,
        plan: &Plan,
        memory: &mut Memory,
        id: &str,
        listed: BTreeSet<Key>,
        changes: BTreeMap<Key, String>,
        cleared: bool,
    ) {
        if let Err(e) = self.forget_unread_wakes(memory, &listed).await {
            tracing::warn!(error = %e, "reading the withdrawn lead digest");
        }
        memory.told.extend(listed.iter().filter(|key| key.0 != Concern::MissingReview).cloned());
        if memory.digest.as_ref().is_none_or(|(old, _)| old != id) {
            memory.recorded = None;
        }
        memory.digest = Some((id.to_owned(), listed));
        if let Err(e) = self.remember_digest_wakes(id, &plan.digest.keys()).await {
            tracing::warn!(error = format!("{e:#}"), "recording the digests that named overdue wakes");
        } else {
            memory.recorded = Some(id.to_owned());
        }
        memory.review_changes = changes;
        if plan.digest.items.iter().any(|item| item.concern == Concern::MissingReview) {
            self.mark_reviews(Some((id, &plan.digest.items))).await;
            for item in &plan.digest.items {
                if item.concern == Concern::MissingReview
                    && let (Some(episode), Some(change)) = (&item.episode, &item.change)
                {
                    let key = (item.concern, item.task.clone(), Some(episode.clone()));
                    memory
                        .pending
                        .insert(key, ants_proto::ReviewBlockerDigest { id: id.to_owned(), change: change.clone() });
                    memory.verified.remove(&(item.concern, item.task.clone(), Some(episode.clone())));
                }
            }
        } else if cleared && !plan.unconfirmed.iter().any(|(concern, _)| *concern == Concern::MissingReview) {
            self.mark_reviews(None).await;
        }
        self.review_alerts(&plan.digest.items, memory, true, Some(id)).await;
    }

    async fn clear_digest(&self, plan: &Plan, memory: &mut Memory, listed: BTreeSet<Key>) {
        if let Some((id, _)) = &memory.digest {
            if plan.digest.notes.is_empty() {
                match self.wakes.withdraw_own(id).await {
                    Ok(_) => {
                        if let Err(e) = self.forget_unread_wakes(memory, &listed).await {
                            tracing::warn!(error = %e, "reading the cleared lead digest");
                        }
                        memory.digest = None;
                        memory.recorded = None;
                        if !plan.unconfirmed.iter().any(|(concern, _)| *concern == Concern::MissingReview) {
                            self.mark_reviews(None).await;
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "withdrawing a cleared blocker from the lead's digest"),
                }
            } else {
                let next = plan.digest.wake_id(self.me);
                let result = if next == *id {
                    Ok(())
                } else {
                    self.wakes
                        .wake_replacing_outcome(&next, digest_thread(self.me), &plan.digest.text(), Some(id))
                        .await
                        .map(|_| ())
                };
                match result {
                    Ok(_) => {
                        if let Err(e) = self.forget_unread_wakes(memory, &listed).await {
                            tracing::warn!(error = %e, "reading the cleared lead digest");
                        }
                        memory.digest = Some((next, listed));
                        memory.recorded = None;
                        if !plan.unconfirmed.iter().any(|(concern, _)| *concern == Concern::MissingReview) {
                            self.mark_reviews(None).await;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "replacing a cleared blocker with the lead's digest note");
                        if let Err(e) = self.forget_unread_wakes(memory, &BTreeSet::new()).await {
                            tracing::warn!(error = %e, "reading a lead digest after a failed replacement");
                        }
                    }
                }
            }
        }
    }

    async fn restore_overdue_wakes(&self, listed: &BTreeSet<Key>, memory: &mut Memory) -> anyhow::Result<()> {
        let overdue =
            listed.iter().filter(|key| key.0 == Concern::OverdueWake && !memory.told.contains(key)).collect::<Vec<_>>();
        if overdue.is_empty() {
            return Ok(());
        }
        let kv = DirectKv::new(self.js, self.domain, ants_proto::ATTEMPTS_BUCKET).await?;
        for key in overdue {
            if self.overdue_wake_taken(&kv, key).await? {
                memory.told.insert(key.clone());
            }
        }
        Ok(())
    }

    async fn overdue_wakes_taken(&self, listed: &BTreeSet<Key>) -> anyhow::Result<bool> {
        let kv = DirectKv::new(self.js, self.domain, ants_proto::ATTEMPTS_BUCKET).await?;
        for key in listed {
            if !self.overdue_wake_taken(&kv, key).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn overdue_wake_taken(&self, kv: &DirectKv, key: &Key) -> anyhow::Result<bool> {
        let messages = digest_wake_messages(kv, self.me, key).await?.0;
        for message in messages {
            if self.wakes.message_taken_up(message).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn remember_digest_wakes(&self, id: &str, listed: &BTreeSet<Key>) -> anyhow::Result<()> {
        let overdue = listed.iter().filter(|key| key.0 == Concern::OverdueWake).collect::<Vec<_>>();
        if overdue.is_empty() {
            return Ok(());
        }
        let kv = DirectKv::new(self.js, self.domain, ants_proto::ATTEMPTS_BUCKET).await?;
        let message = self.wakes.message(id).await?.context("the digest wake has no message")?;
        for key in overdue {
            let key = digest_wake_key(self.me, key);
            for _ in 0..DIGEST_WAKE_WRITES {
                let (mut messages, last) = digest_wake_messages_at(&kv, &key).await?;
                if messages.contains(&message) {
                    break;
                }
                messages.insert(message);
                if kv.update(&key, serde_json::to_vec(&messages)?, last).await? {
                    break;
                }
            }
            let (messages, _) = digest_wake_messages_at(&kv, &key).await?;
            anyhow::ensure!(messages.contains(&message), "the digests naming {key} kept changing");
        }
        Ok(())
    }

    /// Forget only overdue wakes an unread replacement actually removed from the digest. The earlier wake request's
    /// stored outcome can belong to a different digest when its id is used again.
    async fn forget_unread_wakes(
        &self,
        memory: &mut Memory,
        listed: &BTreeSet<Key>,
    ) -> Result<(), ants_proto::provider::RpcError> {
        let Some((id, previous)) = &memory.digest else { return Ok(()) };
        if !previous.iter().any(|key| key.0 == Concern::OverdueWake) || !self.wakes.withdrawn(id).await? {
            return Ok(());
        }
        for key in previous.iter().filter(|key| key.0 == Concern::OverdueWake && !listed.contains(key)) {
            memory.told.remove(key);
        }
        Ok(())
    }

    async fn notices(&self, tells: Vec<super::Tell>, memory: &mut Memory) {
        if memory.sent.len() > SENT_KEPT {
            memory.sent.clear();
        }
        for tell in tells {
            if memory.sent.contains(&tell.id) {
                continue;
            }
            let envelope =
                Envelope { id: tell.id, ..Envelope::on_thread(tell.thread, self.me.clone(), tell.human, tell.text) }
                    .as_notice(tell.kind);
            let msg_id = tell.id.to_string();
            match crate::bus::publish_json(self.js, envelope.subject(), &envelope, Some(&msg_id)).await {
                Ok(_) => {
                    memory.sent.insert(tell.id);
                }
                Err(e) => {
                    tracing::warn!(kind = tell.kind.as_str(), error = format!("{e:#}"), "telling a human of a task");
                }
            }
        }
    }

    async fn mark_reviews(&self, wake: Option<(&str, &[Item])>) {
        let key = format!("{}.lead-review-digest", self.me);
        let result = async {
            let kv = DirectKv::new(self.js, self.domain, ants_proto::ATTEMPTS_BUCKET).await?;
            if let Some((id, items)) = wake {
                let reviews = items
                    .iter()
                    .filter(|item| item.concern == Concern::MissingReview)
                    .filter_map(|item| Some((item.task.clone(), item.episode.clone()?, item.change.clone()?)))
                    .collect();
                kv.put(&key, serde_json::to_vec(&ReviewWake { id: id.to_owned(), reviews })?).await?;
            } else if kv.get(&key).await?.is_some() {
                kv.delete(&key).await?;
            }
            anyhow::Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(error = format!("{error:#}"), "recording missing-review digest recovery for a lead");
        }
    }

    async fn restore_reviews(&self, plan: &Plan, memory: &mut Memory) -> bool {
        let marker = async {
            let kv = DirectKv::new(self.js, self.domain, ants_proto::ATTEMPTS_BUCKET).await?;
            let Some(value) = kv.get(&format!("{}.lead-review-digest", self.me)).await? else {
                return anyhow::Ok(None);
            };
            anyhow::Ok(Some(serde_json::from_slice::<ReviewWake>(&value)?))
        }
        .await;
        let marker = match marker {
            Ok(marker) => marker,
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), "reading missing-review digest recovery for a lead");
                return false;
            }
        };
        if let Some(marker) = marker {
            let mut keys = BTreeSet::new();
            for (task, episode, change) in marker.reviews {
                if !plan.boards.contains(&task.board()) {
                    continue;
                }
                let key = (Concern::MissingReview, task, Some(episode));
                keys.insert(key.clone());
                memory.told.insert(key.clone());
                memory.review_changes.insert(key, change);
            }
            if !keys.is_empty() {
                memory.digest = Some((marker.id, keys));
            }
            memory.restored = true;
            return true;
        }
        if !plan.linked_reviews && self.keeping.is_local() {
            match self.has_review_ledger().await {
                Ok(false) => {
                    memory.restored = true;
                    return true;
                }
                Ok(true) => {}
                Err(error) => {
                    tracing::warn!(
                        error = format!("{error:#}"),
                        "checking prior missing-review digest receipts for a local lead"
                    );
                    return false;
                }
            }
        }
        let boards = plan.boards.iter().cloned().collect::<Vec<_>>();
        let mut receipts = Vec::new();
        for boards in boards.chunks(crate::tasks::keeper::blocker_ledger::MAX_READ_BOARDS) {
            let request = TaskRequest::new(
                &Requester::Ant(self.me.clone()),
                TaskOp::ReadBlockerLedger { boards: boards.to_vec() },
            );
            match self.keeping.ask(&request).await {
                Ok(Some(TaskOutcome::BlockerLedger { ledger })) => receipts.extend(ledger.receipts),
                result => {
                    tracing::warn!(?result, "reading prior missing-review digest receipts for a lead");
                    return false;
                }
            }
        }
        memory.restored = true;
        let latest = receipts
            .iter()
            .filter_map(|receipt| {
                let digest = receipt.review_digest.as_ref()?;
                Some((receipt.review_digest_at.unwrap_or(receipt.first_alerted_at), digest.id.clone()))
            })
            .max();
        if let Some((_, id)) = latest {
            let mut keys = BTreeSet::new();
            for receipt in &receipts {
                let Some(digest) = &receipt.review_digest else { continue };
                if digest.id != id || !receipt.key.incident_id.starts_with("missing_review:") {
                    continue;
                }
                let Some(task) = receipt.key.incident_id.strip_prefix("missing_review:") else {
                    continue;
                };
                let Ok(task) = task.parse::<ants_proto::TaskId>() else {
                    continue;
                };
                let key = (Concern::MissingReview, task, Some(receipt.key.episode_id.clone()));
                keys.insert(key.clone());
                memory.told.insert(key.clone());
                memory.review_changes.insert(key, digest.change.clone());
            }
            if !keys.is_empty() {
                memory.digest = Some((id, keys));
            }
        }
        true
    }

    async fn has_review_ledger(&self) -> anyhow::Result<bool> {
        let kv = DirectKv::new(self.js, self.domain, ants_proto::FORGE_CURSORS_BUCKET).await?;
        Ok(matches!(
            kv.lookup(format!("blocker_ledger.{}", self.me)).await?,
            crate::records::direct_kv::Lookup::Value(_)
        ))
    }

    /// Probe durable alert receipts before waking; record only after publication so a failed wake remains retryable.
    async fn review_alerts(&self, items: &[Item], memory: &mut Memory, claim: bool, digest: Option<&str>) -> bool {
        if !claim && !self.wakes.has_room() {
            return true;
        }
        let mut ok = true;
        for item in items {
            if item.concern != Concern::MissingReview {
                continue;
            }
            let key = (item.concern, item.task.clone(), item.episode.clone());
            if memory.told.contains(&key) && claim && item.change.is_none() {
                continue;
            }
            if !claim
                && (memory.verified.contains(&key)
                    || memory.told.contains(&key)
                        && memory.review_changes.contains_key(&key)
                        && !memory.restored
                        && !memory.pending.contains_key(&key))
            {
                continue;
            }
            let Some(episode) = &item.episode else { continue };
            let expected = digest
                .zip(item.change.as_ref())
                .map(|(id, change)| ants_proto::ReviewBlockerDigest { id: id.to_owned(), change: change.clone() });
            let request = TaskRequest::new(
                &Requester::Ant(self.me.clone()),
                TaskOp::ClaimReviewBlockerAlert {
                    task: item.task.clone(),
                    episode: episode.clone(),
                    claim,
                    escalate_after: self.escalation_nanos(),
                    digest: if claim { expected.clone() } else { None },
                },
            );
            match self.keeping.ask(&request).await {
                Ok(Some(TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest })) if !claim => {
                    memory.told.insert(key.clone());
                    if let Some(digest) = digest {
                        let matches = item.change.as_ref() == Some(&digest.change)
                            && expected.as_ref().is_none_or(|expected| expected.id == digest.id);
                        if matches {
                            memory.verified.insert(key.clone());
                            memory.pending.remove(&key);
                        } else if let Some(expected) = expected.as_ref() {
                            memory.pending.insert(key.clone(), expected.clone());
                        }
                        if memory
                            .digest
                            .as_ref()
                            .is_none_or(|(id, _)| expected.as_ref().is_none_or(|expected| id != &expected.id))
                        {
                            memory.review_changes.insert(key.clone(), digest.change.clone());
                            if let Some((id, keys)) = &mut memory.digest
                                && *id == digest.id
                            {
                                keys.insert(key);
                            } else if memory.digest.is_none() {
                                memory.digest = Some((digest.id, BTreeSet::from([key])));
                            }
                        }
                    } else if let Some(expected) = expected {
                        memory.pending.insert(key, expected);
                    }
                }
                Ok(Some(TaskOutcome::ReviewBlockerAlertClaimed { claimed, digest })) if claim => {
                    if claimed || digest.is_some() || memory.told.contains(&key) {
                        memory.told.insert(key.clone());
                    }
                    if (claimed || digest.is_some())
                        && expected.as_ref().is_none_or(|expected| digest.as_ref() == Some(expected))
                    {
                        memory.verified.insert(key.clone());
                        memory.pending.remove(&key);
                    }
                }
                Ok(Some(TaskOutcome::ReviewBlockerAlertClaimed { .. })) => {
                    if (claim
                        || memory.told.contains(&key)
                            && memory
                                .digest
                                .as_ref()
                                .is_some_and(|(id, _)| expected.as_ref().is_some_and(|expected| id == &expected.id)))
                        && let Some(expected) = expected
                    {
                        memory.pending.insert(key, expected);
                    }
                }
                result => {
                    tracing::warn!(?result, claim, "reading or recording a missing-review digest alert");
                    ok = false;
                    if claim && let Some(expected) = expected {
                        memory.pending.insert(key, expected);
                    }
                }
            }
        }
        ok
    }
}

fn digest_changes(digest: &super::Digest, memory: &Memory, listed: &BTreeSet<Key>) -> (BTreeMap<Key, String>, bool) {
    let changes = digest
        .items
        .iter()
        .filter_map(|item| {
            item.change.as_ref().map(|change| ((item.concern, item.task.clone(), item.episode.clone()), change.clone()))
        })
        .collect::<BTreeMap<_, _>>();
    let updated = changes
        .iter()
        .any(|(key, change)| listed.contains(key) && memory.review_changes.get(key).is_some_and(|old| old != change));
    (changes, updated)
}

fn digest_wake_key(lead: &UserId, key: &Key) -> String {
    let named = format!("{}\0{}", key.1, key.2.as_deref().unwrap_or_default());
    let hash = ring::digest::digest(&ring::digest::SHA256, named.as_bytes());
    format!("{lead}.digest-wake.{}", data_encoding::HEXLOWER.encode(hash.as_ref()))
}

async fn digest_wake_messages(kv: &DirectKv, lead: &UserId, key: &Key) -> anyhow::Result<(BTreeSet<Uuid>, u64)> {
    digest_wake_messages_at(kv, &digest_wake_key(lead, key)).await
}

async fn digest_wake_messages_at(kv: &DirectKv, key: &str) -> anyhow::Result<(BTreeSet<Uuid>, u64)> {
    let (found, last) = kv.lookup_last(key).await?;
    let messages = match found {
        crate::records::direct_kv::Lookup::Value(value) => serde_json::from_slice(&value)?,
        crate::records::direct_kv::Lookup::NoValue => BTreeSet::new(),
        crate::records::direct_kv::Lookup::NoBucket => anyhow::bail!("the attempts bucket is missing"),
    };
    Ok((messages, last))
}

/// The usual digest id, changed only for an overdue wake that an unread digest lost before it could be read.
async fn digest_id(
    digest: &super::Digest,
    lead: &UserId,
    wakes: &OwnWakes,
) -> Result<String, ants_proto::provider::RpcError> {
    let base = digest.wake_id(lead);
    if !digest.items.iter().any(|item| item.concern == Concern::OverdueWake) {
        return Ok(base);
    }
    let mut id = base.clone();
    let mut retry = 0u64;
    while wakes.withdrawn(&id).await? {
        retry += 1;
        id = format!("{base}:wake-retry:{retry}");
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use ants_test_support::NatsServer;
    use ants_test_support::user as p;

    use ants_proto::TaskId;

    use super::super::Concern;
    use super::*;
    use crate::sync::MutexExt as _;

    struct Fixture {
        _server: NatsServer,
        js: jetstream::Context,
        client: async_nats::Client,
        stores: Stores,
        me: UserId,
        wakes: OwnWakes,
        marks: DirectKv,
        sent: Arc<Mutex<Vec<Envelope>>>,
        fail: Arc<AtomicBool>,
    }

    impl Fixture {
        async fn start() -> Option<Self> {
            let server = NatsServer::start()?;
            let (client, js) = crate::tasks::tests::connect(&server).await;
            crate::tasks::tests::with_log(&js).await;
            js.create_key_value(crate::hub::colony_config(Duration::from_mins(2))).await.unwrap();
            crate::bus::ensure_stream(&js).await.unwrap();
            let stores = Stores::open(&js, None).await.unwrap();
            let me = p("zelda");
            let marks = crate::bus::ensure_attempts(&js, None, &me).await.unwrap();
            let sent = Arc::new(Mutex::new(Vec::new()));
            let fail = Arc::new(AtomicBool::new(false));
            let outbox: crate::mcp::Outbox = {
                let sent = sent.clone();
                let fail = fail.clone();
                let js = js.clone();
                Arc::new(move |envelope| {
                    let (sent, js) = (sent.clone(), js.clone());
                    let fail = fail.clone();
                    Box::pin(async move {
                        anyhow::ensure!(!fail.swap(false, Ordering::SeqCst), "digest publish failed");
                        crate::bus::publish(&js, &envelope).await?;
                        sent.locked().push(envelope);
                        Ok(())
                    })
                })
            };
            let wakes = OwnWakes::of(&me, &js, outbox, crate::pool::SessionStore::memory(), marks.clone());
            Some(Self { _server: server, js, client, stores, me, wakes, marks, sent, fail })
        }

        fn lead(&self) -> Leads<'_> {
            Leads {
                me: &self.me,
                js: &self.js,
                domain: None,
                stores: self.stores.clone(),
                keeping: Keeping::local(self.client.clone(), self.js.clone(), None),
                wakes: self.wakes.clone(),
                clocks: Clocks::default(),
                escalate_after: None,
                tick: Duration::from_mins(1),
            }
        }

        async fn heartbeat(&self) {
            let entry = ants_test_support::colony_entry(self.me.as_str(), "mac");
            let key = subject::kv(COLONY_BUCKET, entry.key());
            self.js.publish(key, serde_json::to_vec(&entry).unwrap().into()).await.unwrap().await.unwrap();
        }

        async fn take(&self, index: usize) {
            let message = self.sent.locked()[index].clone();
            let attempts = crate::delivery::attempts::Attempts::new(self.marks.clone(), self.me.clone());
            assert!(matches!(
                attempts.take_up(&message, std::time::SystemTime::now()).await.unwrap(),
                crate::delivery::attempts::TakenUp::Started(_)
            ));
        }
    }

    fn digest_item(concern: Concern, task: &str) -> Item {
        let task: TaskId = task.parse().unwrap();
        Item {
            concern,
            task: task.clone(),
            priority: 2,
            episode: (concern == Concern::OverdueWake).then(|| format!("wake:{task}")),
            change: None,
            line: task.to_string(),
        }
    }

    fn digest_plan(items: &[Item]) -> Plan {
        Plan { digest: super::super::Digest { items: items.to_vec(), notes: Vec::new() }, ..Plan::default() }
    }

    fn digest_key(item: &Item) -> Key {
        (item.concern, item.task.clone(), item.episode.clone())
    }

    fn board_led_by(me: &UserId, now: chrono::DateTime<chrono::Utc>) -> (Board, TeamDirectory) {
        let board = serde_json::from_value(serde_json::json!({
            "prefix": "sq", "title": "Squid", "team": "squid", "owner": "alice",
            "created_by": "alice", "created_at": now,
        }))
        .unwrap();
        let mut directory = TeamDirectory::default();
        directory.create(ants_proto::Team::new(p("squid"), me.clone(), p("alice")), None).unwrap();
        (board, directory)
    }

    async fn durable_review(fixture: &Fixture, board: &Board, directory: &TeamDirectory, task: &TaskId) {
        fixture.stores.boards.put("sq", serde_json::to_vec(board).unwrap()).await.unwrap();
        let teams = crate::teams::open(&fixture.js, None).await.unwrap();
        assert!(crate::teams::write(&teams, directory, 0).await.unwrap());
        crate::hub::apply(
            &fixture.js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeCursors, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = DirectKv::new(&fixture.js, None, ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
        let record = serde_json::json!({
            "assessment":{"key":{"task":task,"origin":"https://hub.example","account":"quang","repo":"ants","number":443,"head":"abcdef"},
                "disposition":"gap","reason":"missing_aspects","missing":[],"covered":[],"uncertain":[],"lost_approval":null,"approval_only":null,"covered_at":null,"source":null},
            "episode":"episode","ended":false,"duration":ants_proto::REVIEW_BLOCKER_AFTER_NS + 1,
            "last_sample":null,"last_server":null,"session":null,"task_cursor":0,"board_cursor":0,"task_revision":0,
            "board_revision":0,"child_revisions":{},"forge_revision":0,"aliases_revision":0,"watermark":null,"timer_evidence":{},"receipts":{}
        });
        kv.put(&format!("first_review.{}", task.key()), serde_json::to_vec(&record).unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn missing_review_escalates_at_the_reached_tier_and_stays_at_the_board_when_disabled() {
        let Some(fixture) = Fixture::start().await else { return };
        let (mut board, _) = board_led_by(&fixture.me, chrono::Utc::now());
        let mut directory = TeamDirectory::default();
        directory.create(ants_proto::Team::new(p("root"), fixture.me.clone(), p("alice")), None).unwrap();
        directory.create(ants_proto::Team::new(p("squid"), p("other"), p("alice")), Some(&p("root"))).unwrap();
        board.team = p("squid");
        let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
        let history = fixture.stores.task(&ids[0]).await.unwrap().unwrap();
        let stored = ants_client::tasks::StoredTask { task: history.task, last: history.last };
        let review = ReviewBlocker {
            task: stored.task.id.clone(),
            episode: Some("episode".into()),
            pull_request: "https://hub.example/quang/ants#443".into(),
            head: Some("abcdef".into()),
            verified_nanos: ants_proto::REVIEW_BLOCKER_AFTER_NS + 9,
            status: ReviewBlockerStatus::Gap,
            cause_code: "missing_aspects".into(),
            cause: "missing".into(),
            next_safe_action: "retry".into(),
        };
        let mut snapshot = WorkSnapshot {
            boards: vec![Watched { board, tasks: vec![stored] }],
            unreadable: BTreeSet::new(),
            queue: QueueSnapshot::default(),
            policy: None,
            focus_tasks: None,
            reviews: Some(vec![review.clone()]),
        };
        let mut lead = fixture.lead();
        lead.escalate_after = Some(Duration::from_nanos(10));
        assert!(lead.look(&directory, &snapshot).await.unwrap().digest.items.is_empty());
        snapshot.reviews =
            Some(vec![ReviewBlocker { verified_nanos: ants_proto::REVIEW_BLOCKER_AFTER_NS + 10, ..review.clone() }]);
        assert_eq!(lead.look(&directory, &snapshot).await.unwrap().digest.items.len(), 1);
        for disabled in [None, Some(Duration::ZERO)] {
            lead.escalate_after = disabled;
            snapshot.reviews = Some(vec![ReviewBlocker {
                verified_nanos: ants_proto::REVIEW_BLOCKER_AFTER_NS + 100,
                ..review.clone()
            }]);
            assert!(lead.look(&directory, &snapshot).await.unwrap().digest.items.is_empty());
        }
        directory = TeamDirectory::default();
        directory.create(ants_proto::Team::new(p("squid"), fixture.me.clone(), p("alice")), None).unwrap();
        assert_eq!(lead.look(&directory, &snapshot).await.unwrap().digest.items.len(), 1);
    }

    #[tokio::test]
    async fn missing_review_gap_to_hold_clears_but_gap_to_unknown_preserves_the_unread_digest() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task: TaskId = "sq-one".parse().unwrap();
        let key = (Concern::MissingReview, task.clone(), Some("episode".to_owned()));
        let initial = Plan {
            digest: super::super::Digest {
                items: vec![Item {
                    concern: Concern::MissingReview,
                    task: task.clone(),
                    priority: 2,
                    episode: Some("episode".into()),
                    change: Some("cause".into()),
                    line: "missing".into(),
                }],
                notes: Vec::new(),
            },
            ..Plan::default()
        };
        let id = initial.digest.wake_id(&fixture.me);
        lead.wakes.wake(&id, digest_thread(&fixture.me), &initial.digest.text()).await.unwrap();
        let mut memory = Memory {
            told: BTreeSet::from([key.clone()]),
            digest: Some((id.clone(), BTreeSet::from([key.clone()]))),
            review_changes: BTreeMap::from([(key.clone(), "cause".into())]),
            ..Memory::default()
        };
        lead.act(
            Plan {
                unconfirmed: BTreeSet::from([(Concern::MissingReview, task.clone())]),
                digest: super::super::Digest { notes: vec!["unknown".into()], ..super::super::Digest::default() },
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1);
        assert!(memory.digest.is_some());
        let held = Plan {
            digest: super::super::Digest { notes: vec!["held".into()], ..super::super::Digest::default() },
            ..Plan::default()
        };
        lead.act(held, &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 2);
        assert!(fixture.sent.locked()[1].text.contains("0 tasks need"));
        assert!(fixture.sent.locked()[1].text.contains("held"));
        assert!(!memory.told.contains(&key));
        let old = fixture.sent.locked()[0].id;
        let mark =
            crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &old, &p("alice"), None).await.unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
    }

    #[tokio::test]
    async fn missing_review_replaces_a_changed_cause_from_fresh_lead_memory_without_realerting() {
        let Some(fixture) = Fixture::start().await else { return };
        let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
        let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
        durable_review(&fixture, &board, &directory, &ids[0]).await;
        let lead = fixture.lead();
        let item = |change: &str| Item {
            concern: Concern::MissingReview,
            task: ids[0].clone(),
            priority: 2,
            episode: Some("episode".into()),
            change: Some(change.into()),
            line: format!("missing: {change}"),
        };
        let plan = |change: &str| Plan {
            digest: super::super::Digest { items: vec![item(change)], notes: Vec::new() },
            ..Plan::default()
        };
        let mut memory = Memory::default();
        let kv = DirectKv::new(&fixture.js, None, ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
        let record_key = format!("first_review.{}", ids[0].key());
        let mut record: serde_json::Value =
            serde_json::from_slice(&kv.get(&record_key).await.unwrap().unwrap()).unwrap();
        record["duration"] = ants_proto::REVIEW_BLOCKER_AFTER_NS.into();
        kv.put(&record_key, serde_json::to_vec(&record).unwrap()).await.unwrap();
        assert!(lead.review_alerts(&[item("first")], &mut memory, true, Some("digest")).await);
        assert!(memory.told.is_empty());
        record["duration"] = (ants_proto::REVIEW_BLOCKER_AFTER_NS + 1).into();
        kv.put(&record_key, serde_json::to_vec(&record).unwrap()).await.unwrap();
        lead.act(plan("first"), &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 1);
        let old = fixture.sent.locked()[0].id;
        let mut fresh = Memory::default();
        lead.act(plan("second"), &mut fresh).await;
        assert_eq!(fixture.sent.locked().len(), 2);
        assert_ne!(old, fixture.sent.locked()[1].id);
        assert!(fixture.sent.locked()[1].text.contains("second"));
        let mark =
            crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &old, &p("alice"), None).await.unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
        let key = (Concern::MissingReview, ids[0].clone(), Some("episode".to_owned()));
        assert_eq!(fresh.review_changes.get(&key).map(String::as_str), Some("second"));
        let mut restarted = Memory::default();
        lead.act(plan("second"), &mut restarted).await;
        assert_eq!(fixture.sent.locked().len(), 2);
    }

    #[tokio::test]
    async fn missing_review_restarted_lead_clears_held_and_resolved_but_preserves_unknown() {
        for ending in ["held", "resolved", "unknown"] {
            let Some(fixture) = Fixture::start().await else { return };
            let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
            let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
            durable_review(&fixture, &board, &directory, &ids[0]).await;
            let history = fixture.stores.task(&ids[0]).await.unwrap().unwrap();
            let stored = ants_client::tasks::StoredTask { task: history.task, last: history.last };
            let boards = vec![Watched { board, tasks: vec![stored] }];
            let lead = fixture.lead();
            let plan = |reviews| {
                let snapshot = WorkSnapshot {
                    boards: boards.clone(),
                    unreadable: BTreeSet::new(),
                    queue: QueueSnapshot::default(),
                    policy: None,
                    focus_tasks: None,
                    reviews: Some(reviews),
                };
                let (lead, directory) = (&lead, &directory);
                async move { lead.look(directory, &snapshot).await.unwrap() }
            };
            let review =
                crate::tasks::blockers::reviews(&lead.keeping, &fixture.me, None, None).await.unwrap().remove(0);
            let mut memory = Memory::default();
            let initial = plan(vec![review.clone()]).await;
            let wake_id = initial.digest.wake_id(&fixture.me);
            lead.act(initial, &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 1, "{ending}");
            let old = fixture.sent.locked()[0].id;
            let kv = DirectKv::new(&fixture.js, None, ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
            let key = format!("first_review.{}", ids[0].key());
            let mut record: serde_json::Value = serde_json::from_slice(&kv.get(&key).await.unwrap().unwrap()).unwrap();
            if ending == "held" {
                record["assessment"]["disposition"] = "held".into();
                record["assessment"]["reason"] = "board_paused".into();
                record["ended"] = true.into();
            } else if ending == "resolved" {
                record["assessment"]["disposition"] = "covered".into();
                record["assessment"]["reason"] = "approved".into();
                record["ended"] = true.into();
            } else {
                record["assessment"]["disposition"] = "unknown".into();
                record["assessment"]["reason"] = "forge_stale".into();
            }
            kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
            let reviews = crate::tasks::blockers::reviews(&lead.keeping, &fixture.me, None, None).await.unwrap();
            let mut fresh = Memory::default();
            fixture.lead().act(plan(reviews).await, &mut fresh).await;
            if ending == "unknown" {
                assert_eq!(fixture.sent.locked().len(), 1);
                assert!(fresh.digest.as_ref().is_some_and(|(id, _)| id == &wake_id));
            } else {
                let mark = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &old, &p("alice"), None)
                    .await
                    .unwrap();
                assert!(
                    matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me),
                    "{ending}"
                );
                if ending == "held" {
                    assert_eq!(fixture.sent.locked().len(), 2);
                    assert!(fixture.sent.locked()[1].text.contains("held"));
                } else {
                    assert_eq!(fixture.sent.locked().len(), 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn missing_review_retries_failed_changed_claim_without_realerting() {
        for (fresh, private_first) in [(false, false), (true, false), (true, true)] {
            let Some(fixture) = Fixture::start().await else { return };
            let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
            let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
            durable_review(&fixture, &board, &directory, &ids[0]).await;
            let lead = fixture.lead();
            let item = |change: &str| Item {
                concern: Concern::MissingReview,
                task: ids[0].clone(),
                priority: 2,
                episode: Some("episode".into()),
                change: Some(change.into()),
                line: change.into(),
            };
            let plan = |change: &str| Plan {
                digest: super::super::Digest { items: vec![item(change)], notes: Vec::new() },
                boards: BTreeSet::from([board.prefix.clone()]),
                ..Plan::default()
            };
            let mut memory = Memory::default();
            lead.act(plan("A"), &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 1);
            let held = Arc::new(Mutex::new(Vec::new()));
            lead.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(held.clone())]);
            lead.act(plan("B"), &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 2);
            assert_eq!(held.locked().len(), 1);
            async fn private(fixture: &Fixture, task: &TaskId, change: &str, shared: &str) {
                let kv = DirectKv::new(&fixture.js, None, ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
                let ledger: serde_json::Value =
                    serde_json::from_slice(&kv.get(&format!("blocker_ledger.{}", fixture.me)).await.unwrap().unwrap())
                        .unwrap();
                assert_eq!(ledger["receipts"][0]["review_digest"]["change"], shared);
                let record: serde_json::Value =
                    serde_json::from_slice(&kv.get(&format!("first_review.{}", task.key())).await.unwrap().unwrap())
                        .unwrap();
                assert_eq!(record["digests"][format!("alert:{}", fixture.me)]["change"], change);
            }
            private(&fixture, &ids[0], "A", "A").await;
            if private_first {
                let kv = DirectKv::new(&fixture.js, None, ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
                let key = format!("first_review.{}", ids[0].key());
                let mut record: serde_json::Value =
                    serde_json::from_slice(&kv.get(&key).await.unwrap().unwrap()).unwrap();
                record["digests"][format!("alert:{}", fixture.me)] = serde_json::json!({
                    "id": plan("B").digest.wake_id(&fixture.me), "change": "B"
                });
                kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
                private(&fixture, &ids[0], "B", "A").await;
            }
            if fresh {
                memory = Memory::default();
            }
            lead.act(plan("B"), &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 2);
            private(&fixture, &ids[0], "B", "B").await;
            let mut restarted = Memory::default();
            fixture.lead().act(plan("B"), &mut restarted).await;
            assert_eq!(fixture.sent.locked().len(), 2);
        }
    }

    #[tokio::test]
    async fn failed_recovery_does_not_stop_stalls_or_notices_and_oversized_scopes_are_bounded() {
        let Some(fixture) = Fixture::start().await else { return };
        let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
        let ids = crate::tasks::tests::fill(&fixture.js, "sq", 2, 1, 64).await;
        durable_review(&fixture, &board, &directory, &ids[0]).await;
        let lead = fixture.lead();
        let held = Arc::new(Mutex::new(Vec::new()));
        lead.keeping.fail_next([
            crate::tasks::keeper::tests::Fault::Unanswered(held.clone()),
            crate::tasks::keeper::tests::Fault::Unanswered(held.clone()),
            crate::tasks::keeper::tests::Fault::Unanswered(held.clone()),
        ]);
        let tell = super::super::Tell {
            human: p("alice"),
            kind: ants_proto::NoticeKind::TaskAssigned,
            id: Uuid::now_v7(),
            thread: "task-sq-one".parse().unwrap(),
            text: "human notice".into(),
        };
        let tell_id = tell.id;
        let stall = |task| super::super::Stall { task, last: 1, reason: "due".into(), recover: false, focus_seq: None };
        let mut first = Memory::default();
        lead.act(
            Plan {
                boards: BTreeSet::from([board.prefix.clone()]),
                linked_reviews: true,
                stalls: vec![stall(ids[0].clone()), stall(ids[1].clone())],
                tells: vec![tell],
                ..Plan::default()
            },
            &mut first,
        )
        .await;
        assert!(first.sent.contains(&tell_id));
        {
            let held = held.locked();
            assert!(held.iter().any(|request| matches!(&request.op, TaskOp::Change { task, .. } if task == &ids[0])));
            assert!(held.iter().any(|request| matches!(&request.op, TaskOp::Change { task, .. } if task == &ids[1])));
            assert!(held.iter().any(|request| matches!(&request.op, TaskOp::ReadBlockerLedger { .. })));
        }
        let held = Arc::new(Mutex::new(Vec::new()));
        lead.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(held.clone())]);
        let mut no_stalls = Memory::default();
        lead.act(
            Plan { boards: BTreeSet::from([board.prefix.clone()]), linked_reviews: true, ..Plan::default() },
            &mut no_stalls,
        )
        .await;
        assert!(held.locked().iter().any(|request| matches!(&request.op, TaskOp::ReadBlockerLedger { .. })));
        assert!(!no_stalls.restored);
        for n in 0..257 {
            let prefix = format!("b{n:03}");
            let mut board = board.clone();
            board.prefix = prefix.parse().unwrap();
            fixture.stores.boards.put(&prefix, serde_json::to_vec(&board).unwrap()).await.unwrap();
        }
        let boards = (0..257).map(|n| format!("b{n:03}").parse().unwrap()).collect();
        let mut memory = Memory::default();
        assert!(lead.restore_reviews(&Plan { boards, linked_reviews: true, ..Plan::default() }, &mut memory).await);
        assert!(memory.restored);
    }

    #[tokio::test]
    async fn missing_review_failed_clear_keeps_marker_and_absent_marker_recovers_the_ledger() {
        for fail_clear in [true, false] {
            let Some(fixture) = Fixture::start().await else { return };
            let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
            let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
            durable_review(&fixture, &board, &directory, &ids[0]).await;
            let lead = fixture.lead();
            let item = Item {
                concern: Concern::MissingReview,
                task: ids[0].clone(),
                priority: 2,
                episode: Some("episode".into()),
                change: Some("gap".into()),
                line: "gap".into(),
            };
            let plan =
                Plan { digest: super::super::Digest { items: vec![item], notes: Vec::new() }, ..Plan::default() };
            let wake_id = plan.digest.wake_id(&fixture.me);
            lead.act(plan, &mut Memory::default()).await;
            assert_eq!(fixture.sent.locked().len(), 1);
            let old = fixture.sent.locked()[0].id;
            let marker = format!("{}.lead-review-digest", fixture.me);
            let hash = ring::digest::digest(&ring::digest::SHA256, format!("ants\0{wake_id}").as_bytes());
            let wake_key = format!("{}.wake.{}", fixture.me, data_encoding::HEXLOWER.encode(hash.as_ref()));
            let wake = fixture.marks.get(&wake_key).await.unwrap().unwrap();
            if fail_clear {
                fixture.marks.put(&wake_key, b"invalid".to_vec()).await.unwrap();
            } else {
                fixture.marks.delete(&marker).await.unwrap();
            }
            let empty = || Plan { boards: BTreeSet::from([board.prefix.clone()]), ..Plan::default() };
            let mut first = Memory::default();
            lead.act(empty(), &mut first).await;
            if fail_clear {
                assert!(fixture.marks.get(&marker).await.unwrap().is_some());
                fixture.marks.put(&wake_key, wake).await.unwrap();
            }
            let mut fresh = Memory::default();
            fixture.lead().act(empty(), &mut fresh).await;
            let mark = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &old, &p("alice"), None)
                .await
                .unwrap();
            assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
        }
    }

    #[tokio::test]
    async fn missing_review_digest_names_owner_and_keeps_held_outside_the_count() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let (board, directory) = board_led_by(&fixture.me, chrono::Utc::now());
        let ids = crate::tasks::tests::fill(&fixture.js, "sq", 1, 1, 64).await;
        let history = fixture.stores.task(&ids[0]).await.unwrap().unwrap();
        let stored = ants_client::tasks::StoredTask { task: history.task, last: history.last };
        let review = ReviewBlocker {
            task: stored.task.id.clone(),
            episode: Some("episode".into()),
            pull_request: "https://hub.example/quang/ants#443".into(),
            head: Some("abcdef".into()),
            verified_nanos: 601_000_000_000,
            status: ReviewBlockerStatus::Gap,
            cause_code: "missing_aspects".into(),
            cause: "review failed".into(),
            next_safe_action: "reopen the review".into(),
        };
        let mut snapshot = WorkSnapshot {
            boards: vec![Watched { board, tasks: vec![stored] }],
            unreadable: BTreeSet::new(),
            queue: QueueSnapshot::default(),
            policy: None,
            focus_tasks: None,
            reviews: Some(vec![review.clone()]),
        };
        let plan = lead.look(&directory, &snapshot).await.unwrap();
        assert_eq!(plan.digest.items.len(), 1);
        let text = plan.digest.text();
        assert!(
            text.contains("owner alice")
                && text.contains("#443")
                && text.contains("abcdef")
                && text.contains("601s")
                && text.contains("reopen"),
            "{text}"
        );
        snapshot.reviews = Some(vec![ReviewBlocker { status: ReviewBlockerStatus::Held, ..review.clone() }]);
        let plan = lead.look(&directory, &snapshot).await.unwrap();
        assert!(plan.digest.items.is_empty());
        assert!(plan.digest.notes.iter().any(|note| note.contains("held") && note.contains("owner alice")));
        assert!(!plan.unconfirmed.contains(&(Concern::MissingReview, ids[0].clone())));
        snapshot.reviews = Some(vec![ReviewBlocker { status: ReviewBlockerStatus::Unknown, ..review }]);
        let plan = lead.look(&directory, &snapshot).await.unwrap();
        assert!(plan.unconfirmed.contains(&(Concern::MissingReview, ids[0].clone())));
    }

    #[tokio::test]
    async fn missing_review_replaces_changed_causes_without_realerting_or_replacing_elapsed_time() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task: TaskId = "sq-one".parse().unwrap();
        let item = |change: &str, elapsed: u64| super::super::Item {
            concern: Concern::MissingReview,
            task: task.clone(),
            priority: 2,
            episode: Some("episode".into()),
            change: Some(change.into()),
            line: format!("for {elapsed}s: {change}"),
        };
        let plan = |change: &str, elapsed| Plan {
            digest: super::super::Digest { items: vec![item(change, elapsed)], notes: Vec::new() },
            ..Plan::default()
        };
        let initial = plan("first obstacle", 601);
        let key = (Concern::MissingReview, task.clone(), Some("episode".to_owned()));
        let wake = initial.digest.wake_id(&fixture.me);
        lead.wakes.wake(&wake, digest_thread(&fixture.me), &initial.digest.text()).await.unwrap();
        let mut memory = Memory {
            told: BTreeSet::from([key.clone()]),
            digest: Some((wake.clone(), BTreeSet::from([key.clone()]))),
            review_changes: BTreeMap::from([(key, "first obstacle".to_owned())]),
            ..Memory::default()
        };
        lead.act(plan("first obstacle", 602), &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 1);
        lead.act(plan("changed obstacle", 603), &mut memory).await;
        lead.act(plan("changed obstacle", 604), &mut memory).await;
        let sent = fixture.sent.locked().clone();
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0].id, sent[1].id);
        assert!(sent[1].text.contains("changed obstacle"));
        let mark = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &sent[0].id, &p("alice"), None)
            .await
            .unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
    }

    #[tokio::test]
    async fn an_unconfirmed_item_defers_replacement_until_the_prior_digest_can_be_replaced() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let id = |name: &str| format!("sq-{name}").parse::<TaskId>().unwrap();
        let digest = |names: &[&str]| super::super::Digest {
            notes: Vec::new(),
            items: names
                .iter()
                .map(|name| super::super::Item {
                    concern: Concern::Held,
                    task: id(name),
                    priority: 2,
                    episode: None,
                    change: None,
                    line: format!("held task {name}"),
                })
                .collect(),
        };
        let mut memory = Memory::default();
        lead.act(Plan { digest: digest(&["a", "b"]), ..Plan::default() }, &mut memory).await;
        lead.act(
            Plan {
                digest: digest(&["b", "c"]),
                unconfirmed: BTreeSet::from([(Concern::Held, id("a"))]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1, "the partial read leaves the original wake in place");
        lead.act(Plan { digest: digest(&["a", "b", "c"]), ..Plan::default() }, &mut memory).await;
        lead.act(Plan { digest: digest(&["b", "c", "d"]), ..Plan::default() }, &mut memory).await;
        let sent = fixture.sent.locked().clone();
        assert_eq!(sent.len(), 3);
        for wake in &sent[..2] {
            let mark = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &wake.id, &p("alice"), None)
                .await
                .unwrap();
            assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
        }
        assert!(sent[2].text.contains("held task d"));
        assert_eq!(
            crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &sent[2].id, &p("alice"), None)
                .await
                .unwrap(),
            None,
            "only the last digest is still unread"
        );
    }

    #[tokio::test]
    async fn an_unread_overdue_wake_stays_in_the_digest_through_progress_until_silence_returns() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task = "sq-run".parse::<TaskId>().unwrap();
        let wake = (Concern::OverdueWake, task.clone(), Some("wake".to_owned()));
        let item = Item {
            concern: Concern::OverdueWake,
            task,
            priority: 2,
            episode: wake.2.clone(),
            change: None,
            line: "a silent turn".to_owned(),
        };
        let mut memory = Memory::default();
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item.clone()], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1);
        lead.act(Plan { queued_wakes: BTreeSet::from([wake.clone()]), ..Plan::default() }, &mut memory).await;
        assert!(memory.told.contains(&wake), "progress is affirmative but does not forget a prior alert");
        assert_eq!(fixture.sent.locked().len(), 1);
        assert!(memory.digest.is_some(), "the unread digest stays available to the lead");
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1, "the waiting digest already names the wake");
        let message = fixture.sent.locked()[0].id;
        assert!(crate::delivery::queue::mark(&fixture.marks, &fixture.me, &message).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn an_unread_overdue_wake_replaced_by_other_work_is_told_again_when_silence_returns() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task = "sq-run".parse::<TaskId>().unwrap();
        let wake = (Concern::OverdueWake, task.clone(), Some("wake".to_owned()));
        let item = Item {
            concern: Concern::OverdueWake,
            task,
            priority: 2,
            episode: wake.2.clone(),
            change: None,
            line: "a silent turn".to_owned(),
        };
        let other = |task: &str| Item {
            concern: Concern::Held,
            task: task.parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        };
        let mut memory = Memory::default();
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item.clone()], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        lead.act(Plan { queued_wakes: BTreeSet::from([wake.clone()]), ..Plan::default() }, &mut memory).await;
        let new = Item {
            concern: Concern::Held,
            task: "sq-other".parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        };
        lead.act(
            Plan {
                digest: super::super::Digest { items: vec![new], notes: Vec::new() },
                queued_wakes: BTreeSet::from([wake.clone()]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 2, "progress does not block a digest for other work");
        assert!(!memory.told.contains(&wake), "the unread digest naming it was withdrawn");
        let old = fixture.sent.locked()[0].id;
        assert!(matches!(
            crate::delivery::queue::mark(&fixture.marks, &fixture.me, &old).await.unwrap(),
            Some(ants_proto::MessageMark::Withdrawn { .. })
        ));
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item.clone()], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 3, "the wake needs a new digest once silence returns");
        let (initial, resent) = {
            let sent = fixture.sent.locked();
            (sent[0].wake_id().map(str::to_owned), sent[2].wake_id().map(str::to_owned))
        };
        assert_ne!(initial, resent);
        assert!(fixture.sent.locked()[2].text.contains("a silent turn"));
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item.clone()], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 3, "the resent digest is also told only once");
        lead.act(
            Plan {
                digest: super::super::Digest { items: vec![other("sq-next")], notes: Vec::new() },
                queued_wakes: BTreeSet::from([wake.clone()]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        memory = Memory::default();
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 5);
        let (retry, restarted) = {
            let sent = fixture.sent.locked();
            (sent[2].wake_id().map(str::to_owned), sent[4].wake_id().map(str::to_owned))
        };
        assert_ne!(retry, restarted, "restart still sees the withdrawn retry");
    }

    #[tokio::test]
    async fn a_failed_replacement_does_not_lose_an_unread_overdue_wake() {
        for retry_replacement in [false, true] {
            let Some(fixture) = Fixture::start().await else { return };
            let lead = fixture.lead();
            let a = digest_item(Concern::OverdueWake, "sq-a");
            let b = digest_item(Concern::Held, "sq-b");
            let mut memory = Memory::default();
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            let first = fixture.sent.locked()[0].clone();
            fixture.fail.store(true, Ordering::SeqCst);
            let mut replacement = digest_plan(std::slice::from_ref(&b));
            replacement.queued_wakes.insert(digest_key(&a));
            lead.act(replacement, &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 1);
            assert!(fixture.wakes.withdrawn(first.wake_id().unwrap()).await.unwrap());
            assert!(!memory.told.contains(&digest_key(&a)));
            if retry_replacement {
                lead.act(digest_plan(std::slice::from_ref(&b)), &mut memory).await;
                assert_eq!(fixture.sent.locked().len(), 2);
            }
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            let sent = fixture.sent.locked().clone();
            assert_eq!(sent.len(), if retry_replacement { 3 } else { 2 });
            assert!(sent.last().unwrap().text.contains("sq-a"));
            assert_ne!(sent.last().unwrap().wake_id(), first.wake_id());
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), sent.len(), "the retry is told only once");
        }
    }

    #[tokio::test]
    async fn an_older_digests_replacement_outcome_cannot_forget_a_taken_up_wake() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let z = digest_item(Concern::Held, "sq-z");
        let b = digest_item(Concern::Held, "sq-b");
        let a = digest_item(Concern::OverdueWake, "sq-a");
        let mut memory = Memory::default();
        lead.act(digest_plan(std::slice::from_ref(&z)), &mut memory).await;
        lead.act(digest_plan(std::slice::from_ref(&b)), &mut memory).await;
        let b_id = fixture.sent.locked()[1].wake_id().unwrap().to_owned();
        lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
        fixture.take(2).await;
        let message = fixture.sent.locked()[2].id;
        assert!(fixture.wakes.message_taken_up(message).await.unwrap());
        let mut progress = digest_plan(std::slice::from_ref(&b));
        progress.queued_wakes.insert(digest_key(&a));
        lead.act(progress, &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 3, "the prior id is sent only once");
        assert!(memory.told.contains(&digest_key(&a)), "the stored outcome of {b_id} did not withdraw A");
        lead.act(digest_plan(&[a.clone(), b]), &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 3, "A was taken up and B is already told");
        assert!(memory.told.contains(&digest_key(&a)));
    }

    #[tokio::test]
    async fn an_overdue_wake_read_in_another_digest_is_not_retried_after_a_clear_or_restart() {
        for restart in [false, true] {
            let Some(fixture) = Fixture::start().await else { return };
            let lead = fixture.lead();
            let a = digest_item(Concern::OverdueWake, "sq-a");
            let b = digest_item(Concern::FocusHold, "sq-b");
            let mut memory = Memory::default();
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            lead.act(digest_plan(&[a.clone(), b]), &mut memory).await;
            fixture.take(1).await;
            let wake = fixture.sent.locked()[0].wake_id().unwrap().to_owned();
            assert!(fixture.wakes.withdrawn(&wake).await.unwrap());
            if restart {
                memory = Memory::default();
            }
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
            assert_eq!(fixture.sent.locked().len(), 2, "A was read in A+B, so it is not retried");
            assert!(memory.told.contains(&digest_key(&a)));
        }
    }

    #[tokio::test]
    async fn clearing_a_focus_still_names_an_unread_overdue_wake() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let a = digest_item(Concern::OverdueWake, "sq-a");
        let b = digest_item(Concern::FocusHold, "sq-b");
        let mut memory = Memory::default();
        lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
        lead.act(digest_plan(&[a.clone(), b]), &mut memory).await;
        lead.act(digest_plan(std::slice::from_ref(&a)), &mut memory).await;
        let sent = fixture.sent.locked().clone();
        assert_eq!(sent.len(), 3, "the unread A+B digest cannot carry A away when B clears");
        assert!(sent[2].text.contains("sq-a"));
        assert_ne!(sent[2].wake_id(), sent[0].wake_id());
    }

    #[tokio::test]
    async fn a_taken_up_overdue_wake_is_not_told_again_after_replacement_and_silence() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task = "sq-run".parse::<TaskId>().unwrap();
        let wake = (Concern::OverdueWake, task.clone(), Some("wake".to_owned()));
        let item = Item {
            concern: Concern::OverdueWake,
            task,
            priority: 2,
            episode: wake.2.clone(),
            change: None,
            line: "silent".to_owned(),
        };
        let new = Item {
            concern: Concern::Held,
            task: "sq-other".parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        };
        let mut memory = Memory::default();
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item.clone()], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        let message = fixture.sent.locked()[0].clone();
        let attempts = crate::delivery::attempts::Attempts::new(fixture.marks.clone(), fixture.me.clone());
        assert!(matches!(
            attempts.take_up(&message, std::time::SystemTime::now()).await.unwrap(),
            crate::delivery::attempts::TakenUp::Started(_)
        ));
        lead.act(Plan { queued_wakes: BTreeSet::from([wake.clone()]), ..Plan::default() }, &mut memory).await;
        lead.act(
            Plan {
                digest: super::super::Digest { items: vec![new], notes: Vec::new() },
                queued_wakes: BTreeSet::from([wake.clone()]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert!(memory.told.contains(&wake), "a digest taken up counts as told");
        lead.act(
            Plan { digest: super::super::Digest { items: vec![item], notes: Vec::new() }, ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 2);
        assert!(matches!(
            crate::delivery::queue::mark(&fixture.marks, &fixture.me, &message.id).await.unwrap(),
            Some(ants_proto::MessageMark::Started { .. })
        ));
    }

    #[tokio::test]
    async fn progress_of_one_told_wake_does_not_wake_for_the_remaining_digest() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task = "sq-run".parse::<TaskId>().unwrap();
        let wake = (Concern::OverdueWake, task.clone(), Some("wake".to_owned()));
        let item = Item {
            concern: Concern::OverdueWake,
            task,
            priority: 2,
            episode: wake.2.clone(),
            change: None,
            line: "silent".to_owned(),
        };
        let remaining = Item {
            concern: Concern::Held,
            task: "sq-other".parse().unwrap(),
            priority: 2,
            episode: None,
            change: None,
            line: "held".to_owned(),
        };
        let mut memory = Memory::default();
        lead.act(
            Plan {
                digest: super::super::Digest { items: vec![item, remaining.clone()], notes: Vec::new() },
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        lead.act(
            Plan {
                digest: super::super::Digest { items: vec![remaining], notes: Vec::new() },
                queued_wakes: BTreeSet::from([wake.clone()]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1, "nothing new was added");
        assert!(memory.told.contains(&wake));
        let message = fixture.sent.locked()[0].id;
        assert!(crate::delivery::queue::mark(&fixture.marks, &fixture.me, &message).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_cleared_item_does_not_block_a_new_digest_when_its_holder_later_fails() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let a: TaskId = "sq-a".parse().unwrap();
        let digest = |concern, task: TaskId| super::super::Digest {
            notes: Vec::new(),
            items: vec![super::super::Item {
                concern,
                line: task.to_string(),
                task,
                priority: 2,
                episode: None,
                change: None,
            }],
        };
        let mut memory = Memory::default();
        lead.act(Plan { digest: digest(Concern::Held, a.clone()), ..Plan::default() }, &mut memory).await;
        lead.act(Plan::default(), &mut memory).await;
        for _ in 0..2 {
            lead.act(
                Plan {
                    digest: digest(Concern::Stalled, "sq-b".parse().unwrap()),
                    unconfirmed: BTreeSet::from([(Concern::Held, a.clone())]),
                    ..Plan::default()
                },
                &mut memory,
            )
            .await;
        }
        let sent = fixture.sent.locked().clone();
        assert_eq!(sent.len(), 2);
        assert!(sent[1].text.contains("sq-b"));
        let replaced = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &sent[0].id, &p("alice"), None)
            .await
            .unwrap();
        assert!(matches!(replaced, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
    }

    #[tokio::test]
    async fn a_cleared_focus_hold_withdraws_the_last_digest_or_replaces_it_with_remaining_work() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let task = |s: &str| format!("sq-{s}").parse::<TaskId>().unwrap();
        let item = |concern, task: TaskId| super::super::Item {
            concern,
            task,
            priority: 2,
            episode: None,
            change: None,
            line: "work".into(),
        };
        let digest = |items| super::super::Digest { items, notes: Vec::new() };
        let mut memory = Memory::default();
        lead.act(
            Plan { digest: digest(vec![item(Concern::FocusHold, task("focus"))]), ..Plan::default() },
            &mut memory,
        )
        .await;
        lead.act(Plan::default(), &mut memory).await;
        lead.act(Plan::default(), &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 1, "clearing withdraws without sending an empty digest");
        let wake = fixture.sent.locked()[0].id;
        let mark =
            crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &wake, &p("alice"), None).await.unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
        assert!(memory.digest.is_none());
        lead.act(
            Plan {
                digest: digest(vec![item(Concern::FocusHold, task("focus")), item(Concern::Stalled, task("stalled"))]),
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        lead.act(
            Plan { digest: digest(vec![item(Concern::Stalled, task("stalled"))]), ..Plan::default() },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 3, "the remaining work is shown without the cleared focus");
        assert!(!fixture.sent.locked()[2].text.contains("Focused work held"), "{}", fixture.sent.locked()[2].text);
    }

    #[tokio::test]
    async fn freezing_a_focus_replaces_the_queued_digest_and_an_unchanged_observation_sends_nothing() {
        use ants_proto::{
            DepKind, Dependency, FocusChange, FocusEvent, Milestone, MilestoneChange, MilestoneEvent, MilestoneId,
        };

        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let now = "2026-12-21T12:00:00Z".parse::<chrono::DateTime<chrono::Utc>>().unwrap();
        let (board, directory) = board_led_by(&fixture.me, now);
        let focused: TaskId = "sq-focus".parse().unwrap();
        let held: TaskId = "sq-held".parse().unwrap();
        let mut held_task = ants_proto::TaskDraft::new("Held", 2).task(held.clone(), &p("alice"), now).unwrap();
        held_task.deps.push(Dependency { kind: DepKind::DiscoveredFrom, on: focused.clone() });
        let focused_task = ants_proto::TaskDraft::new("Focused", 2).task(focused.clone(), &p("alice"), now).unwrap();
        let tasks = TaskSet::new([focused_task.clone(), held_task.clone()]);
        let watched = [Watched {
            board,
            tasks: vec![
                ants_client::tasks::StoredTask { task: focused_task, last: 1 },
                ants_client::tasks::StoredTask { task: held_task, last: 2 },
            ],
        }];
        let milestone: MilestoneId = "ms-focus".parse().unwrap();
        let event =
            |change| MilestoneEvent { milestone: milestone.clone(), by: p("alice"), at: now, request: None, change };
        let mut milestone = Milestone::created(
            &event(MilestoneChange::Created {
                name: "Focus".into(),
                owner_board: "sq".parse().unwrap(),
                release_version: Some("1.0".into()),
                local_owner: p("alice"),
            }),
            1,
        )
        .unwrap();
        milestone.apply(&event(MilestoneChange::Activated { reason: None }), 2).unwrap();
        milestone
            .apply(
                &event(MilestoneChange::ScopeAdded { tasks: vec![focused.clone()], blocker: false, reason: None }),
                3,
            )
            .unwrap();
        let mut policy = FocusPolicy { milestones: vec![milestone], ..FocusPolicy::default() };
        policy.focus.apply(
            &FocusEvent {
                by: p("alice"),
                at: now,
                request: None,
                change: FocusChange::FocusSet {
                    board: "sq".parse().unwrap(),
                    milestone: Some("ms-focus".parse().unwrap()),
                    reason: "focus".into(),
                },
            },
            4,
        );
        let clocks = Clocks::default();
        let empty = BTreeSet::new();
        let failed_holders = BTreeSet::new();
        let look = |policy: &FocusPolicy| {
            plan(&Look {
                me: &fixture.me,
                directory: &directory,
                boards: &watched,
                unreadable_boards: &empty,
                entries: &[],
                failed_holders: &failed_holders,
                colony: None,
                policy: Some(policy),
                focus_tasks: Some(&tasks),
                clocks: &clocks,
                escalate_after: None,
                now,
            })
        };
        let mut memory = Memory::default();
        let before = look(&policy);
        assert!(before.digest.text().contains("backlog off"), "{}", before.digest.text());
        assert!(before.digest.text().contains("ants milestone scope-add ms-focus sq-held"), "{}", before.digest.text());
        lead.act(before, &mut memory).await;
        lead.act(look(&policy), &mut memory).await;
        assert_eq!(fixture.sent.locked().len(), 1, "the unchanged backlog observation sends nothing");
        policy.milestones[0].apply(&event(MilestoneChange::Frozen { reason: "cut".into() }), 5).unwrap();
        let frozen = look(&policy);
        assert!(frozen.digest.text().contains("frozen"), "{}", frozen.digest.text());
        assert!(frozen.digest.text().contains("ants task why sq-held"), "{}", frozen.digest.text());
        assert!(!frozen.digest.text().contains("ants milestone scope-add"), "{}", frozen.digest.text());
        lead.act(frozen, &mut memory).await;
        lead.act(look(&policy), &mut memory).await;
        let sent = fixture.sent.locked().clone();
        assert_eq!(sent.len(), 2, "freeze replaces the unread backlog digest, then an unchanged freeze sends nothing");
        assert_ne!(sent[0].id, sent[1].id);
        assert!(sent[0].text.contains("scope-add"), "{}", sent[0].text);
        assert!(sent[1].text.contains("frozen") && sent[1].text.contains("ants task why sq-held"), "{}", sent[1].text);
        let mark = crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &sent[0].id, &p("alice"), None)
            .await
            .unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
        assert!(fixture.marks.get(ants_proto::message_mark_key(&fixture.me, &sent[1].id)).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn incomplete_focus_evidence_preserves_a_remote_pair_until_a_complete_read_clears_it() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let focused: TaskId = "sq-focus".parse().unwrap();
        let held: TaskId = "web-held".parse().unwrap();
        let item = |task: &TaskId| super::super::Item {
            concern: Concern::FocusHold,
            task: task.clone(),
            priority: 2,
            episode: Some("web-held:blocked_by".into()),
            change: None,
            line: "sq-focus depends on web-held".into(),
        };
        let digest = |task| super::super::Digest { items: vec![item(task)], notes: Vec::new() };
        let mut memory = Memory::default();
        lead.act(Plan { digest: digest(&held), ..Plan::default() }, &mut memory).await;
        lead.act(
            Plan {
                unconfirmed: BTreeSet::from([(Concern::FocusHold, focused)]),
                focus_unconfirmed: true,
                ..Plan::default()
            },
            &mut memory,
        )
        .await;
        assert_eq!(fixture.sent.locked().len(), 1);
        assert_eq!(memory.told.len(), 1);
        assert!(memory.digest.is_some());
        let wake = fixture.sent.locked()[0].id;
        assert!(fixture.marks.get(ants_proto::message_mark_key(&fixture.me, &wake)).await.unwrap().is_none());
        lead.act(Plan::default(), &mut memory).await;
        assert!(memory.told.is_empty());
        assert!(memory.digest.is_none());
        let mark =
            crate::delivery::attempts::withdraw(&fixture.marks, &fixture.me, &wake, &p("alice"), None).await.unwrap();
        assert!(matches!(mark, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == fixture.me));
    }

    #[tokio::test]
    async fn work_refresh_reads_milestones_focus_and_global_tasks_without_false_empty_results() {
        use ants_proto::{
            FOCUS_KEY, FocusChange, FocusEvent, FocusRecord, FocusTable, Milestone, MilestoneChange, MilestoneEvent,
            MilestoneId, MilestoneRecord,
        };

        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let directory = TeamDirectory::default();
        let first = lead.read_work(&directory, &[]).await;
        assert_eq!(first.policy, Some(FocusPolicy::default()));
        assert!(first.focus_tasks.unwrap().is_empty());
        let board: BoardPrefix = "sq".parse().unwrap();
        let milestone: MilestoneId = "ms-focus".parse().unwrap();
        let event = MilestoneEvent {
            milestone: milestone.clone(),
            by: p("alice"),
            at: chrono::Utc::now(),
            request: None,
            change: MilestoneChange::Created {
                name: "Focus".into(),
                owner_board: board.clone(),
                release_version: None,
                local_owner: p("alice"),
            },
        };
        let value = Milestone::created(&event, 1).unwrap();
        fixture
            .stores
            .tasks
            .put(
                &milestone.key(),
                serde_json::to_vec(&MilestoneRecord { event, milestone: value, pending: Vec::new() }).unwrap(),
            )
            .await
            .unwrap();
        let event = FocusEvent {
            by: p("alice"),
            at: chrono::Utc::now(),
            request: None,
            change: FocusChange::FocusSet {
                board: board.clone(),
                milestone: Some(milestone.clone()),
                reason: "plan".into(),
            },
        };
        let mut table = FocusTable::default();
        table.apply(&event, 2);
        fixture.stores.tasks.put(FOCUS_KEY, serde_json::to_vec(&FocusRecord { event, table }).unwrap()).await.unwrap();
        let refreshed = lead.read_work(&directory, &[]).await;
        assert_eq!(refreshed.policy.as_ref().unwrap().focus.focus(&board), Some(&milestone));
        assert_eq!(refreshed.policy.as_ref().unwrap().milestones[0].id, milestone);
        fixture.stores.tasks.put("_m.id.ms-bad", b"{".to_vec()).await.unwrap();
        let incomplete = lead.read_work(&directory, &[]).await;
        assert!(incomplete.policy.is_none() && incomplete.focus_tasks.is_none());
        let bad: MilestoneId = "ms-bad".parse().unwrap();
        let event = MilestoneEvent {
            milestone: bad.clone(),
            by: p("alice"),
            at: chrono::Utc::now(),
            request: None,
            change: MilestoneChange::Created {
                name: "Repaired".into(),
                owner_board: board,
                release_version: None,
                local_owner: p("alice"),
            },
        };
        let value = Milestone::created(&event, 3).unwrap();
        fixture
            .stores
            .tasks
            .put(
                &bad.key(),
                serde_json::to_vec(&MilestoneRecord { event, milestone: value, pending: Vec::new() }).unwrap(),
            )
            .await
            .unwrap();
        assert!(lead.read_work(&directory, &[]).await.policy.is_some());
    }

    #[tokio::test]
    #[expect(clippy::disallowed_methods, reason = "observe which direct-get requests the lead sends")]
    async fn a_heartbeat_burst_reuses_work_on_a_populated_board() {
        let Some(fixture) = Fixture::start().await else { return };
        crate::hub::apply(
            &fixture.js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeCursors, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let lead = fixture.lead();
        let mut directory = TeamDirectory::default();
        directory.create(ants_proto::Team::new(p("squid"), fixture.me.clone(), p("alice")), None).unwrap();
        assert!(crate::teams::write(&fixture.stores.teams, &directory, 0).await.unwrap());
        let board: ants_proto::Board = serde_json::from_value(serde_json::json!({
            "prefix": "sq", "title": "Squid", "team": "squid", "owner": "alice",
            "created_by": "alice", "created_at": chrono::Utc::now(),
        }))
        .unwrap();
        fixture.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
        let ids = crate::tasks::tests::fill(&fixture.js, "sq", 32, 3, 1024).await;
        for id in ids {
            let task = fixture.stores.last(&id).await.unwrap().unwrap();
            let board = super::super::super::queue::OfBoard { team: Some(p("squid")), paused: false };
            let row = super::super::super::queue::candidate(&task, &board, chrono::Utc::now()).unwrap();
            fixture.stores.queue.put(&row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
        }
        fixture.heartbeat().await;
        let mut reads = fixture.client.subscribe("$JS.API.DIRECT.GET.>").await.unwrap();
        fixture.client.flush().await.unwrap();
        let count = async {
            let task = subject::kv_stream(TASKS_BUCKET);
            let queue = subject::kv_stream(TASK_QUEUE_BUCKET);
            let colony = subject::kv_stream(COLONY_BUCKET);
            let (mut saw_tasks, mut saw_queue) = (false, false);
            while let Some(request) = reads.next().await {
                let subject = request.subject.as_str();
                if subject.ends_with(&colony) {
                    break;
                }
                saw_tasks |= subject.ends_with(&task);
                saw_queue |= subject.ends_with(&queue);
            }
            assert!(saw_tasks && saw_queue, "startup read both populated work streams before sampling colony");
            let (_, bytes_before) = crate::tasks::tests::received(&fixture.client);
            for _ in 0..12 {
                fixture.heartbeat().await;
            }
            let mut colony_reads = 0;
            let mut work_reads = 0;
            let mut deadline = Instant::now() + Duration::from_secs(8);
            while let Ok(Some(request)) = tokio::time::timeout_at(deadline, reads.next()).await {
                let subject = request.subject.as_str();
                colony_reads += usize::from(subject.ends_with(&colony));
                work_reads += usize::from(subject.ends_with(&task) || subject.ends_with(&queue));
                if colony_reads == 1 {
                    deadline = (Instant::now() + DEBOUNCE).min(deadline);
                }
            }
            let (_, bytes_after) = crate::tasks::tests::received(&fixture.client);
            eprintln!(
                "12 heartbeats: {work_reads} task/queue reads, {colony_reads} colony reads, {} received bytes",
                bytes_after - bytes_before
            );
            assert_eq!((work_reads, colony_reads), (0, 1));
        };
        tokio::select! {
            () = Box::pin(lead.run()) => panic!("lead loop stopped"),
            result = tokio::time::timeout(Duration::from_secs(20), count) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn a_slow_holder_read_recovers_before_the_leads_digest_loses_an_entry() {
        use crate::tasks::tests::ReadKind;

        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let mut directory = TeamDirectory::default();
        let mut team = ants_proto::Team::new(p("squid"), fixture.me.clone(), p("alice"));
        team.members.push(p("dev-a"));
        directory.create(team, None).unwrap();
        let board: Board = serde_json::from_value(serde_json::json!({
            "prefix": "sq", "title": "Squid", "team": "squid", "owner": "alice",
            "created_by": "alice", "created_at": chrono::Utc::now(),
        }))
        .unwrap();
        let id: TaskId = "sq-a".parse().unwrap();
        let mut task = ants_proto::TaskDraft::new("Build", 2).task(id, &p("alice"), chrono::Utc::now()).unwrap();
        task.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-a") });
        let stored = ants_client::tasks::StoredTask { task: task.clone(), last: 1 };
        let watched = [Watched { board, tasks: vec![stored] }];
        let of = crate::tasks::queue::OfBoard { team: Some(p("squid")), paused: false };
        let row = crate::tasks::queue::candidate(&task, &of, chrono::Utc::now()).unwrap();
        fixture.stores.queue.put(&row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
        fixture.stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
        let started = Instant::now();
        let snapshot = lead.entries(&directory, &watched).await;
        assert!(started.elapsed() < Duration::from_millis(3800), "a slow holder recovers before its full delay");
        assert!(snapshot.failed_holders.is_empty(), "{:?}", snapshot.failed_holders);
        assert_eq!(snapshot.entries, [row]);
        assert_eq!(lead.entries(&directory, &watched).await.entries, snapshot.entries);
    }

    /// Wait until `fixture` sent `count` wakes while `lead` runs; how long it took.
    async fn until_sent(fixture: &Fixture, lead: &Leads<'_>, count: usize) -> Duration {
        let started = Instant::now();
        let sent = async {
            while fixture.sent.locked().len() < count {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            () = Box::pin(lead.run()) => panic!("lead loop stopped"),
            result = tokio::time::timeout(Duration::from_secs(20), sent) => result.unwrap(),
        }
        started.elapsed()
    }

    #[tokio::test]
    async fn an_overdue_wake_reaches_the_lead_once_across_a_restart() {
        let Some(fixture) = Fixture::start().await else { return };
        let mut directory = TeamDirectory::default();
        let mut team = ants_proto::Team::new(p("squid"), fixture.me.clone(), p("alice"));
        team.members.push(p("dev-a"));
        directory.create(team, None).unwrap();
        assert!(crate::teams::write(&fixture.stores.teams, &directory, 0).await.unwrap());
        let board: Board = serde_json::from_value(serde_json::json!({
            "prefix": "sq", "title": "Squid", "team": "squid", "owner": "alice",
            "created_by": "alice", "created_at": chrono::Utc::now(),
        }))
        .unwrap();
        fixture.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
        let id: TaskId = "sq-run".parse().unwrap();
        let since = chrono::Utc::now() - chrono::TimeDelta::minutes(30);
        let mut task =
            ants_proto::TaskDraft::new("Build run".to_owned(), 2).task(id.clone(), &p("alice"), since).unwrap();
        task.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-a") });
        task.state = ants_proto::TaskState::Active;
        task.attempt = Some(ants_proto::Attempt {
            fence: 3,
            ant: p("dev-a"),
            thread: ants_proto::ThreadId::generate(),
            machine: "mac".parse().unwrap(),
            started_at: since,
            branch: None,
            ended: None,
            trails: ants_proto::AttemptTrails::Required,
            trail_runs: Vec::new(),
            no_trail: None,
        });
        let event = ants_proto::TaskEvent {
            task: id.clone(),
            by: p("alice"),
            at: since,
            fence: None,
            request: Some(Uuid::now_v7()),
            change: TaskChange::Noted { note: "started".to_owned() },
        };
        let record = ants_proto::TaskRecord { event, task: task.clone() };
        fixture
            .js
            .publish(subject::kv(TASKS_BUCKET, id.key()), serde_json::to_vec(&record).unwrap().into())
            .await
            .unwrap()
            .await
            .unwrap();
        let of_board = super::super::super::queue::OfBoard { team: Some(p("squid")), paused: false };
        let row = super::super::super::queue::candidate(&task, &of_board, chrono::Utc::now()).unwrap();
        fixture.stores.queue.put(&row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
        fixture.heartbeat().await;
        let mut worker = ants_test_support::colony_entry("dev-a", "mac");
        worker.wake_telemetry = Some(ants_proto::WakeTelemetry {
            version: 1,
            truncated: false,
            queue: None,
            wakes: vec![ants_proto::WakeRecord {
                task: id.clone(),
                fence: 3,
                wake_id: crate::tasks::dispatch::start_wake_id(&id, 3),
                queued_at: Some(since),
                delivered_at: None,
                admitted_at: None,
                started_at: None,
                reconcile_attempts: 1,
                capacity_hold: None,
                reconciled_at: Some(chrono::Utc::now()),
            }],
        });
        let key = subject::kv(COLONY_BUCKET, worker.key());
        fixture.js.publish(key, serde_json::to_vec(&worker).unwrap().into()).await.unwrap().await.unwrap();

        let latency = until_sent(&fixture, &fixture.lead(), 1).await;
        eprintln!("an overdue wake reached its lead {latency:?} after the lead's daemon started");
        assert!(latency < Duration::from_secs(10), "{latency:?}");
        let sent = fixture.sent.locked().clone();
        assert!(sent[0].text.contains("wake_queued_undelivered"), "{}", sent[0].text);
        assert!(sent[0].text.contains("sq-run"), "{}", sent[0].text);

        // A restarted lead's daemon remembers nothing it told, and its digest of the same wake is the one sent.
        let restarted = fixture.lead();
        let repeat = async {
            for _ in 0..3 {
                fixture.heartbeat().await;
                tokio::time::sleep(DEBOUNCE + Duration::from_millis(500)).await;
            }
        };
        tokio::select! {
            () = Box::pin(restarted.run()) => panic!("lead loop stopped"),
            () = repeat => {}
        }
        assert_eq!(fixture.sent.locked().len(), 1, "the same wake is told once across a restart");
    }

    #[tokio::test]
    async fn task_queue_and_colony_changes_signal_the_lead() {
        let ant = p("zelda");
        let rights = ants_proto::Permissions::for_user(&ant, ants_proto::Role::Ant);
        let Some(server) = NatsServer::start_with(|_| {
            format!(
                r#"authorization {{ users: [
                {{ user: "setup", password: "setup" }},
                {{ user: "lead", password: "lead", permissions: {{ publish: {:?}, subscribe: {:?} }} }}
            ] }}"#,
                rights.publish, rights.subscribe
            )
        }) else {
            return;
        };
        let connect = |user: &str| async_nats::ConnectOptions::with_user_and_password(user.to_owned(), user.to_owned());
        let js = jetstream::new(connect("setup").connect(&server.url).await.unwrap());
        crate::tasks::tests::with_log(&js).await;
        js.create_key_value(crate::hub::colony_config(Duration::from_mins(2))).await.unwrap();
        let lead = jetstream::new(
            connect("lead")
                .custom_inbox_prefix(ants_proto::inbox_prefix(&ant))
                .request_timeout(Some(Duration::from_secs(5)))
                .connect(&server.url)
                .await
                .unwrap(),
        );
        let mut watches = Box::pin(Watches::open(&lead)).await.unwrap();
        let stream = subject::kv_stream(TASKS_BUCKET);
        let before = crate::bus::server_now(&lead, &stream).await.unwrap();
        for (bucket, key, expected) in [
            (TASKS_BUCKET, "sq.task", Change::Work),
            (TASK_QUEUE_BUCKET, "zelda.sq.task", Change::Work),
            (COLONY_BUCKET, "zelda", Change::Colony),
        ] {
            js.publish(subject::kv(bucket, key), "{}".into()).await.unwrap().await.unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), watches.next()).await.unwrap(),
                expected,
                "{bucket}"
            );
        }
        let after = crate::bus::server_now(&lead, &stream).await.unwrap();
        assert!(after >= before);
        assert!(crate::bus::server_now(&js, "missing").await.is_err());

        let mut directory = TeamDirectory::default();
        let team = p("squid");
        let owner = p("alice");
        directory.create(ants_proto::Team::new(team.clone(), ant.clone(), owner.clone()), None).unwrap();
        let mut acknowledgements = Vec::new();
        for n in 0..=ants_client::lasts::MULTI_LAST_MAX {
            let board = Board {
                prefix: format!("b{n:04}").parse().unwrap(),
                title: "Squid".to_owned(),
                description: None,
                team: team.clone(),
                owner: owner.clone(),
                created_by: owner.clone(),
                created_at: chrono::Utc::now(),
                paused: None,
                reviews: Vec::new(),
                channel: None,
            };
            acknowledgements.push(
                js.publish(
                    subject::kv(ants_proto::BOARDS_BUCKET, &board.prefix),
                    serde_json::to_vec(&board).unwrap().into(),
                )
                .await
                .unwrap(),
            );
        }
        for ack in acknowledgements {
            ack.await.unwrap();
        }
        let stores = Stores::open(&lead, None).await.unwrap();
        let boards = Leads::boards(&stores, &ant, &directory).await.unwrap();
        assert_eq!(boards.len(), ants_client::lasts::MULTI_LAST_MAX + 1);
    }
}
