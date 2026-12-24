//! The worktrees of a retired ant: those nothing would be lost by removing go, the others stay and are named in the
//! retirement's outcome.
//!
//! All three retirements (`ants ant retire`, `ants retire` and the `retire_ant` tool) run [`clean_home`] once the ant
//! stopped, so no prompt of it still works in a worktree. It uses the same checks as every removal of a worktree
//! (`Worktrees::verify`) and finds the repository from the worktrees ([`Worktrees::left_behind`]), so it works after
//! the ant's `[[ant]]` table left the config file. Where the ant is not known to have stopped, [`keep_all`] keeps them
//! all. What stays is noted in the ant's `worktrees.json`, for `ants doctor`.
//!
//! The pull requests a task records merged count as proof, read while the ant's credentials still do ([`read_tasks`]);
//! the saved trail `pr-blocked` is not asked, which needs the ant's tool rules and environment. A pull request merged
//! but not recorded keeps the worktree.

use std::collections::BTreeMap;
use std::path::Path;

use ants_proto::{Task, TaskId, ThreadId, UserId};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use super::state::{Kind, State};
use super::verify::{Evidence, Verdict};
use super::{Worktrees, disk, processes, threads_in};
use crate::monitoring::storage::show_size;
use crate::tasks::Stores;

/// The tasks of an ant's threads, by thread.
pub type Tasks = BTreeMap<ThreadId, Task>;

/// What cleaning an ant's worktrees did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Cleaned {
    /// How many worktrees were removed.
    pub removed: usize,
    /// The worktrees that stay, why, by thread.
    pub kept: Vec<Kept>,
}

/// A worktree that stays: where it is and what removing it would lose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub thread: ThreadId,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    pub why: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
}

impl Cleaned {
    /// The outcome of a retirement, a line each: how many worktrees were removed, then each worktree kept (thread,
    /// task, size, why and path). None when the ant had no worktree.
    pub fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if self.removed == 0 && self.kept.is_empty() {
            return lines;
        }
        lines.push(match self.removed {
            0 => "Removed no worktree.".to_owned(),
            1 => "Removed 1 worktree with nothing to lose.".to_owned(),
            n => format!("Removed {n} worktrees with nothing to lose."),
        });
        match self.kept.len() {
            0 => {}
            1 => lines.push("Kept 1 worktree:".to_owned()),
            n => lines.push(format!("Kept {n} worktrees:")),
        }
        lines.extend(self.kept.iter().map(Kept::line));
        lines
    }
}

impl Kept {
    fn line(&self) -> String {
        let facts: Vec<String> =
            self.task.iter().map(ToString::to_string).chain(self.size_bytes.map(show_size)).collect();
        let facts = if facts.is_empty() { String::new() } else { format!(" ({})", facts.join(", ")) };
        format!("  {}{facts}: {} \u{2014} {}", self.thread, self.why, self.path)
    }
}

/// The tasks the ant's worktrees are of, as `stores` hold them: for each thread under `home` whose task the state file
/// notes, the task. What cannot be read is left out, with a warning, so its worktree has no pull request to prove its
/// commits by. Read before the ant's credentials are revoked, which `stores` are opened with.
pub async fn read_tasks(stores: &Stores, home: &Path) -> Tasks {
    let state = State::load(home);
    let mut tasks = Tasks::new();
    for thread in threads_in(&home.join("worktrees")) {
        let Some(id) = state.task_of(&thread) else { continue };
        match stores.last(id).await {
            Ok(Some(task)) => {
                tasks.insert(thread, task);
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(%thread, task = %id, error = format!("{e:#}"), "reading a worktree's task"),
        }
    }
    tasks
}

/// Remove the worktrees under `home` of the retired `ant` that nothing would be lost by removing, as the checks
/// (`Worktrees::verify`) find them, with `tasks`, the tasks of its threads ([`read_tasks`]), for the pull requests
/// they record merged. The ant must have stopped. Every other worktree stays, and is noted in `<home>/worktrees.json`.
pub async fn clean_home(ant: &UserId, home: &Path, tasks: &Tasks, env: Option<&BTreeMap<String, String>>) -> Cleaned {
    clean_home_scanning(ant, home, tasks, env, |path| processes::in_worktree(path, &[])).await
}

async fn clean_home_scanning(
    ant: &UserId,
    home: &Path,
    tasks: &Tasks,
    env: Option<&BTreeMap<String, String>>,
    scan: fn(&Path) -> std::io::Result<Option<i32>>,
) -> Cleaned {
    let dir = home.join("worktrees");
    let threads = threads_in(&dir);
    if threads.is_empty() {
        return Cleaned::default();
    }
    let Some(worktrees) = Worktrees::left_behind(ant, home).await else {
        return keep_all(home, "not in a git repository").await;
    };
    let Some(env) = env else {
        return keep_all(home, "retired ant's Git environment unavailable").await;
    };
    let fetched = worktrees.fetch_remotes_with(Some(env), &mut Default::default()).await;
    let state = worktrees.state();
    let known = state.snapshot();
    let mut cleaned = Cleaned::default();
    for thread in threads {
        let task = tasks.get(&thread);
        let why = match worktrees.verify(&thread, &Evidence { fetched: &fetched, task, checks: None }).await {
            Verdict::Safe(verified) => {
                let path = worktrees.path(&thread);
                match processes::guard(&path, scan).await {
                    Ok(()) => {
                        match worktrees
                            .remove_verified(
                                &thread,
                                &verified,
                                async |_: &ThreadId| true,
                                async |path: &Path| processes::guard(path, scan).await,
                            )
                            .await
                        {
                            Ok(super::Outcome::Removed) => {
                                state.change(|state| ((), state.worktrees.remove(&thread).is_some()));
                                cleaned.removed += 1;
                                continue;
                            }
                            Ok(super::Outcome::Kept(why)) => why,
                            Err(e) => format!("could not remove it: {e:#}"),
                        }
                    }
                    Err(why) => why,
                }
            }
            Verdict::Kept(why) => why,
        };
        let id = task.map(|task| task.id.clone()).or_else(|| known.task_of(&thread).cloned());
        cleaned.kept.push(kept(&dir, &thread, id, why).await);
    }
    note_kept(state, &cleaned).await;
    cleaned
}

/// Keep every worktree under `home` for `why`, as when the ant is not known to have stopped, so a prompt of it may still
/// work in one.
pub async fn keep_all(home: &Path, why: &str) -> Cleaned {
    let dir = home.join("worktrees");
    let state = super::state::Store::open(home);
    let snapshot = state.snapshot();
    let mut cleaned = Cleaned::default();
    for thread in threads_in(&dir) {
        let task = snapshot.task_of(&thread).cloned();
        cleaned.kept.push(kept(&dir, &thread, task, why.to_owned()).await);
    }
    note_kept(&state, &cleaned).await;
    cleaned
}

async fn kept(dir: &Path, thread: &ThreadId, task: Option<TaskId>, why: String) -> Kept {
    let path = dir.join(thread.as_str());
    let size_bytes = disk::measure(path.clone()).await.ok().map(|usage| usage.bytes);
    Kept { thread: thread.clone(), path: path.display().to_string(), task, why, size_bytes }
}

/// Note in the state file what stays of the worktrees, which `ants doctor` reports.
async fn note_kept(state: &super::state::Store, cleaned: &Cleaned) {
    let now = Utc::now();
    state.change(|state| {
        for kept in &cleaned.kept {
            let entry = state.worktrees.entry(kept.thread.clone()).or_default();
            entry.task = kept.task.clone().or(entry.task.take());
            entry.task_checked |= kept.task.is_some();
            entry.size_bytes = kept.size_bytes;
            entry.size_at = kept.size_bytes.map(|_| now);
            entry.state = Some(Kind::KeptUnsaved);
            entry.why = Some(kept.why.clone());
        }
        ((), !cleaned.kept.is_empty())
    });
    state.save_or_warn().await;
}

#[cfg(test)]
mod tests;
