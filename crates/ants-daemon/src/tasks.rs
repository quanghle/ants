//! The tasks as daemons, the CLI and `ants signer` read and change them: the task log ([`TASKS_BUCKET`]), the boards
//! ([`BOARDS_BUCKET`]) and what is due to whom ([`TASK_QUEUE_BUCKET`]), each read by batched direct gets naming no
//! subject past the messages a stream relayed ([`Stores`]), a board's tasks and the keeper's first view of the log by
//! the last message of each key alone, as the log keeps every record; a change asked of the keeper in `ants signer`
//! ([`keeper::request`]), or made by a daemon without credentials itself, with the same checks ([`keeper::Asker`]).
//! The keeper writes the log by compare-and-set on the whole stream's last message, so each change is decided on
//! every task as the log holds it, and keeps the queue from the log ([`keeper::Keeper`]). The first prompt of each
//! session of an ant holding a task or with one due tells it so ([`note::work_note`]). The daemon starts its ant's
//! tasks as they become due ([`dispatch`]), and keeps their attempts alive and ends them ([`attempts`]), watching their
//! waits ([`waits`]).

use std::future::Future;
use std::time::Duration;

use ants_client::tasks::{self as reading, BoardTasks, KeyMessage, StoredTask, TaskHistory};
use ants_proto::{
    ATTEMPTS_BUCKET, BOARDS_BUCKET, Board, BoardPrefix, HUMANS_BUCKET, IDENTITIES_BUCKET, JsDomain, TASK_QUEUE_BUCKET,
    TASKS_BUCKET, TaskDue, TaskId, UserId,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream;

use crate::records::direct_kv::{DirectKv, Entry, Lookup};

pub mod attempts;
pub mod blockers;
pub mod dispatch;
pub(crate) mod gate;
pub mod keeper;
pub mod leads;
pub mod note;
mod queue;
pub mod reviews;
#[cfg(test)]
pub(crate) mod tests;
mod view;
pub mod waits;
pub(crate) mod wake_progress;

/// A task lookup gets two bounded chances, without treating a timeout as an empty queue or a changed attempt.
pub(super) async fn read_again<T, F, R>(what: &'static str, mut read: F) -> Result<T>
where
    F: FnMut() -> R,
    R: Future<Output = Result<T>>,
{
    for try_number in 0..2 {
        let result = tokio::time::timeout(Duration::from_secs(3), read()).await;
        match result {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) if try_number == 0 && transient(&error) => {
                tracing::debug!(what, error = format!("{error:#}"), "retrying a task lookup");
            }
            Ok(Err(error)) => return Err(error),
            Err(_) if try_number == 0 => {
                tracing::debug!(what, "retrying a timed-out task lookup");
            }
            Err(_) => return Err(gate::ReadTimedOut(what).into()),
        }
    }
    unreachable!()
}

pub(crate) fn transient(error: &anyhow::Error) -> bool {
    if error.is::<gate::ReadTimedOut>() || error.is::<crate::bus::OutOfReach>() {
        return true;
    }
    let text = format!("{error:#}").to_ascii_lowercase();
    text.contains("no answer reading")
        || text.contains("timed out")
        || text
            .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_' | '.'))
            .any(|part| matches!(part.trim_matches('.'), "503" | "429"))
}

/// The stores of the tasks, and those the keeper checks a change against: the team directory, the ants' identity
/// records and the humans' entries.
#[derive(Clone)]
pub struct Stores {
    pub tasks: DirectKv,
    pub boards: DirectKv,
    pub queue: DirectKv,
    pub teams: DirectKv,
    pub identities: DirectKv,
    pub humans: DirectKv,
    attempts: DirectKv,
    #[cfg(test)]
    faults: tests::ReadFaults,
}

impl Stores {
    /// The stores of `js`, as credentials reading them by direct gets naming no subject reach them, the humans'
    /// entries by direct gets naming their key.
    pub async fn open(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Self> {
        Ok(Self {
            tasks: DirectKv::whole(js, js_domain, TASKS_BUCKET).await?.past_relays(),
            boards: DirectKv::whole(js, js_domain, BOARDS_BUCKET).await?.past_relays(),
            queue: DirectKv::whole(js, js_domain, TASK_QUEUE_BUCKET).await?.past_relays(),
            teams: crate::teams::open(js, js_domain).await?,
            identities: DirectKv::whole(js, js_domain, IDENTITIES_BUCKET).await?,
            humans: DirectKv::new(js, js_domain, HUMANS_BUCKET).await?,
            attempts: DirectKv::new(js, js_domain, ATTEMPTS_BUCKET).await?,
            #[cfg(test)]
            faults: tests::ReadFaults::default(),
        })
    }

    pub(crate) async fn loss_evidence(&self, attempt: &ants_proto::Attempt) -> Result<bool> {
        attempts::lost::loss_evidence(&self.attempts, attempt).await
    }

    /// The stores of `js` for `ant`'s daemon, None when they cannot be named or the bus keeps no
    /// [`TASK_QUEUE_BUCKET`] (`ants init` makes it), so a daemon on a bus without the task board neither offers the task
    /// tools nor reads a work note; kept when the hub is out of reach, to read once it is back.
    pub async fn served(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: &UserId) -> Option<Self> {
        let stores = match Self::open(js, js_domain).await {
            Ok(stores) => stores,
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "no task stores");
                return None;
            }
        };
        match stores.queue.exists(ant).await {
            Ok(false) => None,
            Ok(true) | Err(_) => Some(stores),
        }
    }

    /// Task `id` with its history, None when the log holds no such task; a last record that cannot be read fails.
    pub async fn task(&self, id: &TaskId) -> Result<Option<TaskHistory>> {
        #[cfg(test)]
        self.faults.read(tests::ReadKind::History).await?;
        let messages = messages(&self.tasks, &id.key()).await.context("reading the task")?;
        Ok(reading::history_of(id, messages)?)
    }

    /// The task and all records of its attempt, including its start at `fence`.
    pub async fn attempt_history(&self, id: &TaskId, fence: u64) -> Result<Option<TaskHistory>> {
        #[cfg(test)]
        self.faults.history(id).await?;
        let entries =
            self.tasks.entries_after(&id.key(), fence.saturating_sub(1)).await.context("reading the attempt")?;
        let messages = entries.into_iter().filter_map(|entry| match entry {
            Entry::Put { seq, key, value, .. } => Some(KeyMessage { seq, key, value }),
            Entry::Relayed { .. } => None,
        });
        Ok(reading::history_of(id, messages)?)
    }

    /// When the bus stored the given record of this task.
    async fn record_time(&self, id: &TaskId, seq: u64) -> Result<Option<std::time::SystemTime>> {
        let entries = self.tasks.entries_after(&id.key(), seq - 1).await?;
        Ok(entries.into_iter().find_map(|entry| match entry {
            Entry::Put { seq: found, at, .. } if found == seq => Some(at),
            _ => None,
        }))
    }

    /// The full history for a task in a wait-cycle snapshot, or None when its revision or replay differs.
    pub async fn cycle_history(&self, snapshot: &StoredTask) -> Result<Option<TaskHistory>> {
        let messages = messages(&self.tasks, &snapshot.task.id.key()).await.context("reading cycle evidence")?;
        Ok(reading::cycle_history_of(snapshot, messages)?)
    }

    /// Task `id` as its last record holds it, None when the log holds no such task.
    pub async fn last(&self, id: &TaskId) -> Result<Option<ants_proto::Task>> {
        #[cfg(test)]
        self.faults.read(tests::ReadKind::Task).await?;
        let lasts = self.tasks.lasts(&id.key()).await.context("reading the task")?;
        let mut read = reading::board_tasks_of(lasts.messages);
        if let Some(refusal) = read.unreadable.pop() {
            anyhow::bail!("reading task {id}: {refusal}");
        }
        Ok(read.tasks.into_iter().map(|stored| stored.task).find(|task| task.id == *id))
    }

    /// The tasks under `id`, its dotted children and theirs, each as its last record holds it.
    pub async fn descendants(&self, id: &TaskId) -> Result<Vec<ants_proto::Task>> {
        let lasts = self.tasks.lasts(&format!("{}.>", id.key())).await.context("reading the task's children")?;
        Ok(reading::board_tasks_of(lasts.messages).tasks.into_iter().map(|stored| stored.task).collect())
    }

    /// The tasks of board `board`, each as its last record holds it: the last message of each key alone, read as of
    /// one stream sequence ([`DirectKv::lasts`]), whatever history the log keeps of each task.
    pub async fn board_tasks(&self, board: &BoardPrefix) -> Result<BoardTasks> {
        let lasts = self.tasks.lasts(&format!("{board}.>")).await.context("reading the board's tasks")?;
        Ok(reading::board_tasks_of(lasts.messages))
    }

    /// Board `prefix`, None when there is none, it breaks the rules or the bus keeps no [`BOARDS_BUCKET`].
    pub async fn board(&self, prefix: &BoardPrefix) -> Result<Option<Board>> {
        let value = match self.boards.lookup(prefix.as_str()).await.context("reading the board")? {
            Lookup::Value(value) => value,
            Lookup::NoValue | Lookup::NoBucket => return Ok(None),
        };
        Ok(reading::board_of(prefix.as_str(), Some(&value)))
    }

    /// The boards, by prefix.
    pub async fn boards(&self) -> Result<Vec<Board>> {
        Ok(reading::boards_of(messages(&self.boards, ">").await.context("reading the boards")?))
    }

    /// What is due to `holder`, an ant, a team or a human, in the order a daemon takes it up, then what it holds, an
    /// ant's live attempts running or parked ([`TaskDue::is_due`] tells them apart).
    pub async fn due(&self, holder: &UserId) -> Result<Vec<TaskDue>> {
        #[cfg(test)]
        self.faults.read(tests::ReadKind::Queue).await?;
        let latest = self.queue.lasts(&format!("{holder}.>")).await.context("reading what is due")?;
        Ok(reading::due_of(latest.messages))
    }

    /// Queue entries for decisions that require complete coverage of the holder.
    pub async fn due_checked(&self, holder: &UserId) -> Result<Vec<TaskDue>> {
        #[cfg(test)]
        self.faults.read(tests::ReadKind::Queue).await?;
        let latest = self.queue.lasts(&format!("{holder}.>")).await.context("reading what is due")?;
        let (entries, unreadable) = reading::due_snapshot(latest.messages);
        anyhow::ensure!(unreadable.is_empty(), "{} unreadable queue records", unreadable.len());
        Ok(entries)
    }

    /// Every queue entry, so a board can tell whether an own ready task on any board is actually due, as the
    /// dispatcher and the lead see it. A malformed live entry fails the read rather than hiding a dependency.
    pub async fn all_due(&self) -> Result<Vec<TaskDue>> {
        #[cfg(test)]
        self.faults.read(tests::ReadKind::Queue).await?;
        let latest = self.queue.lasts(">").await.context("reading what is due across holders")?;
        let (entries, unreadable) = reading::due_snapshot(latest.messages);
        anyhow::ensure!(unreadable.is_empty(), "{} unreadable queue records", unreadable.len());
        Ok(entries)
    }

    /// The server's time, as the task log's stream tells it: the clock every reader of the tasks shares.
    pub async fn server_now(&self) -> Result<chrono::DateTime<chrono::Utc>> {
        self.tasks.server_now().await
    }

    /// Whether `ant` is an ant of the bus: it has an identity record.
    pub async fn is_ant(&self, ant: &UserId) -> Result<bool> {
        Ok(matches!(self.identities.lookup(ant.as_str()).await?, Lookup::Value(_)))
    }

    /// Whether `human` is a human of the bus: it has an entry.
    async fn is_human(&self, human: &UserId) -> Result<bool> {
        Ok(matches!(self.humans.lookup(human.as_str()).await?, Lookup::Value(_)))
    }
}

/// Every message its writer put under the keys of `kv` matching `filter`, oldest first.
async fn messages(kv: &DirectKv, filter: &str) -> Result<Vec<KeyMessage>> {
    let entries = kv.entries_after(filter, 0).await?;
    Ok(entries
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::Put { seq, key, value, .. } => Some(KeyMessage { seq, key, value }),
            Entry::Relayed { .. } => None,
        })
        .collect())
}
