//! The leads' loop for one ant. While its ant leads a team, changes to the task log, queue and colony prompt a
//! fresh read alongside periodic reconciliation. The loop plans ([`super::plan`]), asks the keeper for stalls, wakes
//! its ant with the digest and sends the notices to humans. An ant that leads no team reads only the directory.

use std::collections::BTreeSet;
use std::time::Duration;

use ants_proto::{
    Board, BoardPrefix, COLONY_BUCKET, ColonyEntry, Envelope, JsDomain, Requester, TASK_QUEUE_BUCKET, TASKS_BUCKET,
    TaskChange, TaskDue, TaskOp, TaskOutcome, TaskRequest, TeamDirectory, UserId, Uuid, subject,
};
use anyhow::Context as _;
use async_nats::jetstream::{self, kv};
use futures::StreamExt as _;
use tokio::time::Instant;

use super::{Clocks, Concern, Key, Look, Plan, Watched, chain, digest_thread, plan};
use crate::provider::wake::OwnWakes;
use crate::records::direct_kv::DirectKv;
use crate::tasks::Stores;
use crate::tasks::keeper::Keeping;
use ants_client::blockers::FocusPolicy;
use ants_proto::TaskSet;

/// The most notice ids remembered as sent, past which the memory starts again: the stream's duplicate window then
/// keeps a notice sent again once.
const SENT_KEPT: usize = 512;
const DEBOUNCE: Duration = Duration::from_secs(2);
const QUEUE_READS_AT_ONCE: usize = 8;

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
    /// What the last digest sent held, less what has since gone.
    told: BTreeSet<Key>,
    /// The wake id of the last digest sent, which the next replaces while unread.
    digest: Option<(String, BTreeSet<Key>)>,
    /// The notices to humans sent.
    sent: BTreeSet<Uuid>,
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
        WorkSnapshot { boards: watched, unreadable: unreadable_boards, queue, policy, focus_tasks }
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
            now,
            clock: ants_client::blockers::Clock::Server,
        };
        let found = ants_client::blockers::derive(&sources);
        result_digest(&mut plan, found, &set, &boards, directory, self.me);
        Some(plan)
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

    async fn act(&self, plan: Plan, memory: &mut Memory) {
        for stall in plan.stalls {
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
        let unconfirmed = |(concern, task, _): &Key| {
            plan.unreadable_boards.contains(&task.board())
                || plan.unconfirmed.contains(&(*concern, task.clone()))
                || (*concern == Concern::FocusHold && plan.focus_unconfirmed)
        };
        let listed = plan.digest.keys();
        memory.told.retain(|key| listed.contains(key) || unconfirmed(key));
        let has_new = !listed.is_subset(&memory.told);
        let focus_cleared = memory.digest.as_ref().is_some_and(|(_, previous)| {
            previous.iter().any(|key| key.0 == Concern::FocusHold && !listed.contains(key) && !unconfirmed(key))
        });
        let replaceable = memory
            .digest
            .as_ref()
            .is_none_or(|(_, previous)| previous.iter().all(|key| !memory.told.contains(key) || !unconfirmed(key)));
        if focus_cleared && listed.is_empty() && replaceable {
            if let Some((id, _)) = &memory.digest {
                match self.wakes.withdraw_own(id).await {
                    Ok(()) => memory.digest = None,
                    Err(e) => tracing::warn!(error = %e, "withdrawing a cleared focus hold from the lead's digest"),
                }
            }
        } else if (has_new || focus_cleared) && self.wakes.has_room() && replaceable {
            let id = plan.digest.wake_id(self.me);
            let text = plan.digest.text();
            let replacing = memory.digest.as_ref().map(|(id, _)| id.as_str());
            match self.wakes.wake_replacing(&id, digest_thread(self.me), &text, replacing).await {
                Ok(_) => {
                    memory.told.extend(listed.iter().cloned());
                    memory.digest = Some((id, listed));
                }
                Err(e) => tracing::warn!(error = %e, "waking a lead with the task boards' digest"),
            }
        }
        if memory.sent.len() > SENT_KEPT {
            memory.sent.clear();
        }
        for tell in plan.tells {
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
}

#[cfg(test)]
mod tests {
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
            let outbox: crate::mcp::Outbox = {
                let sent = sent.clone();
                let js = js.clone();
                Arc::new(move |envelope| {
                    let (sent, js) = (sent.clone(), js.clone());
                    Box::pin(async move {
                        crate::bus::publish(&js, &envelope).await?;
                        sent.locked().push(envelope);
                        Ok(())
                    })
                })
            };
            let wakes = OwnWakes::of(&me, &js, outbox, crate::pool::SessionStore::memory(), marks.clone());
            Some(Self { _server: server, js, client, stores, me, wakes, marks, sent })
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

    #[tokio::test]
    async fn an_unconfirmed_item_defers_replacement_until_the_prior_digest_can_be_replaced() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let id = |name: &str| format!("sq-{name}").parse::<TaskId>().unwrap();
        let digest = |names: &[&str]| super::super::Digest {
            items: names
                .iter()
                .map(|name| super::super::Item {
                    concern: Concern::Held,
                    task: id(name),
                    priority: 2,
                    episode: None,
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
    async fn a_cleared_item_does_not_block_a_new_digest_when_its_holder_later_fails() {
        let Some(fixture) = Fixture::start().await else { return };
        let lead = fixture.lead();
        let a: TaskId = "sq-a".parse().unwrap();
        let digest = |concern, task: TaskId| super::super::Digest {
            items: vec![super::super::Item { concern, line: task.to_string(), task, priority: 2, episode: None }],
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
            line: "work".into(),
        };
        let digest = |items| super::super::Digest { items };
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
            line: "sq-focus depends on web-held".into(),
        };
        let digest = |task| super::super::Digest { items: vec![item(task)] };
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
            let deadline = Instant::now() + DEBOUNCE + Duration::from_secs(1);
            while let Ok(Some(request)) = tokio::time::timeout_at(deadline, reads.next()).await {
                let subject = request.subject.as_str();
                colony_reads += usize::from(subject.ends_with(&colony));
                work_reads += usize::from(subject.ends_with(&task) || subject.ends_with(&queue));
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
