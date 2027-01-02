//! Tasks as humans run them from the command line (`ants task`, `ants board`): the tasks read from the log and the
//! boards ([`ants_daemon::tasks::Stores`]), which tasks are ready and why the others are not computed with
//! [`TaskSet`], the one rule every reader shares; a change asked of `ants keeper` with a human's
//! credentials, or kept by the CLI itself on an open server ([`asker`]); each refusal the keeper answers said as a
//! sentence telling what to do ([`refusal`]); and the tasks printed as lines and tables. The board as `ants board show`
//! prints it is [`board::BoardView`].

#[cfg(test)]
use ants_tui::tasks::{Who, parse_kind, parse_review, parse_state, parse_time};

use ants_client::tasks::StoredTask;
use ants_daemon::tasks::Stores;
use ants_daemon::tasks::keeper::Asker;
use ants_proto::{
    Board, Requester, TASKADM_WAIT, TaskDue, TaskId, TaskOp, TaskOutcome, TaskRefusal, TaskRequest, TaskSet, UserId,
};
use anyhow::{Context as _, Result, bail};

use crate::connection::Nats;
use crate::text::short;

pub mod board {
    pub use ants_tui::tasks::BoardView;
}

/// Every task of every board, each as its key's last record holds it, by board then id; the set of them that ready and
/// why are computed on; and why the last record of any other key cannot be read.
#[derive(Debug, Default)]
pub struct Tasks {
    pub tasks: Vec<StoredTask>,
    pub set: TaskSet,
    pub unreadable: Vec<TaskRefusal>,
    /// What is due or held across boards, as the keeper's queue says it.
    pub queue: Vec<TaskDue>,
}

impl Tasks {
    /// The tasks of `stored`, and those `unreadable`.
    pub fn new(stored: Vec<StoredTask>, unreadable: Vec<TaskRefusal>) -> Self {
        let set = TaskSet::new(stored.iter().map(|s| s.task.clone()));
        Self { tasks: stored, set, unreadable, queue: Vec::new() }
    }

    /// The task `id` with the stream sequence of its last record.
    pub fn get(&self, id: &TaskId) -> Option<&StoredTask> {
        self.tasks.iter().find(|s| s.task.id == *id)
    }
}

/// The boards of `stores`, and every task of them: a task blocked by or a child of a task of another board is ready or
/// not by that task as the log holds it, as for every reader.
pub async fn read_all(stores: &Stores) -> Result<(Vec<Board>, Tasks)> {
    let boards = stores.boards().await?;
    let (mut stored, mut unreadable) = (Vec::new(), Vec::new());
    for board in &boards {
        let read = stores.board_tasks(&board.prefix).await?;
        stored.extend(read.tasks);
        unreadable.extend(read.unreadable);
    }
    Ok((boards, Tasks::new(stored, unreadable)))
}

/// The boards and tasks plus what is due across their holders, for the board view's cap labels.
pub async fn read_all_with_queue(stores: &Stores) -> Result<(Vec<Board>, Tasks)> {
    let (boards, mut read) = read_all(stores).await?;
    read.queue = stores.all_due().await?;
    Ok((boards, read))
}

/// The blocked work of every board read (`boards`, `read`), derived as every client derives it
/// ([`ants_daemon::tasks::blockers`]), the colony's entries and the forge's state read here.
pub async fn blockers(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    stores: &Stores,
    boards: &[Board],
    read: &Tasks,
    reviews: Option<Vec<ants_proto::ReviewBlocker>>,
) -> ants_client::blockers::Blockers {
    let colony = crate::ants::colony::read(js).await.ok();
    let urls = read.set.result_urls();
    let forge = if urls.is_empty() {
        use ants_client::blockers::Forge;
        match ants_daemon::tasks::keeper::announcement(js, domain).await {
            Ok(None) => Forge::None,
            Ok(Some(_)) => Forge::Announced,
            Err(e) => Forge::Unreadable(format!("{e:#}")),
        }
    } else {
        ants_daemon::tasks::blockers::forge(stores, &urls).await
    };
    let read = ants_daemon::tasks::blockers::Read {
        boards,
        tasks: &read.tasks,
        set: &read.set,
        unreadable: &read.unreadable,
        colony: colony.as_deref(),
        forge,
        reviews,
    };
    ants_daemon::tasks::blockers::derive(stores, read, None).await
}

/// A CLI's public keeper read, scoped to a task or board when named.
pub async fn review_blockers(
    nats: &crate::connection::Nats<'_>,
    client: &async_nats::Client,
    board: Option<&ants_proto::BoardPrefix>,
    task: Option<&ants_proto::TaskId>,
) -> Option<Vec<ants_proto::ReviewBlocker>> {
    if nats.me.role.is_human() {
        let shared = crate::shared::client(nats, client.clone(), "ants-cli")?;
        let op = ants_proto::TaskReadOp::ReviewBlockers { board: board.cloned(), task: task.cloned() };
        match crate::cmd::milestone::read_within(&shared, op, std::time::Duration::from_secs(3)).await {
            Ok(ants_proto::TaskReadOutcome::ReviewBlockers { reviews }) => Some(reviews),
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading missing reviews");
                None
            }
            _ => None,
        }
    } else {
        let keeping = ants_daemon::tasks::keeper::Keeping::keeper(client.clone());
        ants_daemon::tasks::blockers::reviews(&keeping, &nats.me.id, board, task).await.ok()
    }
}

/// `found` as lines under a `blockers:` heading ([`ants_tui::tasks::blocker_text`]), then the detectors of `unknown`
/// that could not judge.
pub use ants_tui::tasks::blocker_lines;

/// Where the CLI asks for a change of the tasks: of `ants keeper` with a human's credentials, which write nothing of
/// the log; on an open server, without credentials, of a keeper of its own, which checks as `ants keeper` does. Refused
/// with an ant's credentials, naming the MCP tools through which an ant changes tasks.
pub async fn asker(nats: &Nats<'_>, client: &async_nats::Client, js: &async_nats::jetstream::Context) -> Result<Asker> {
    if !nats.me.role.is_human() {
        bail!(
            "changing tasks with `ants task` needs a human's credentials; those of {} are an ant's: an ant changes tasks \
             through the MCP tools `task`, `task_wait`, `task_done` and `task_release`, which ask the keeper in \
             `ants-server serve` or `ants-server keeper` as the ant",
            nats.me.id
        );
    }
    if nats.creds.is_none() {
        return Asker::local(client.clone(), js, nats.domain).await;
    }
    Ok(Asker::keeper(client.clone()))
}

/// Ask `asker` for `op` as the human `me`: the task changed and the stream sequence of its record, or why not, said as
/// [`outcome`] says it.
pub async fn ask(asker: &Asker, me: &UserId, op: TaskOp) -> Result<(TaskId, u64)> {
    let request = TaskRequest::new(&Requester::Human(me.clone()), op);
    outcome(asker.ask(&request).await.context("asking to change the tasks")?)
}

/// The task an answer of the keeper changed and the stream sequence of its record, or a sentence saying why nothing
/// changed and what to do: None is no keeper answering.
pub fn outcome(outcome: Option<TaskOutcome>) -> Result<(TaskId, u64)> {
    match outcome {
        Some(TaskOutcome::Applied { task, last }) => Ok((task, last)),
        Some(TaskOutcome::Changed { task }) => {
            bail!("task {task} changed meanwhile: `ants task show {task}` reads it again; then ask again")
        }
        Some(TaskOutcome::Refused { refusal: r }) => bail!(refusal(&r)),
        Some(_) => bail!("unexpected blocker ledger answer to a task change"),
        None => bail!(
            "nothing answered within {}: `ants-server keeper` changes the tasks, and `ants doctor` checks whether it \
             answers",
            short(TASKADM_WAIT)
        ),
    }
}

/// `refusal`, an answer of the keeper or a record read, as a sentence saying what to do.
pub use ants_tui::tasks::refusal;

pub use ants_tui::tasks::reviews_text;

/// A task's state as a reader sees it at `now`: `ready` for an open task ready, `blocked` for an open one that is not,
/// else its state.
#[cfg(test)]
pub use ants_tui::tasks::status;

/// `tasks` as a table: id, priority, state at `now`, assignee, area and title.
pub use ants_tui::tasks::table;

/// A task in one line, as a change prints it: `sq-1rm [open] P2 dev-a: title`.
pub use ants_tui::tasks::line;

/// Why `task` is not ready at `now`, a line each, or that it is ready; for a task neither open nor deferred, its state.
pub use ants_tui::tasks::why_lines;

/// Task `task`, its last record at stream sequence `last`, as `ants task show` prints it at `now`, with the questions of
/// `asked` that are on its threads.
pub use ants_tui::tasks::show_lines;

#[cfg(test)]
mod tests;
