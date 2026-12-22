//! Making a thread's worktree again, once removed, on the branch it was on: from the remote while that still has the
//! branch, else from the ant's `worktree_base`, never overwriting commits only the local branch holds.

use std::path::{Path, PathBuf};

use ants_proto::ThreadId;
use anyhow::{Context as _, Result, bail};
use chrono::Utc;

use super::branches::shorten;
use super::state::Removed;
use super::{Base, FETCH_TIMEOUT, Worktrees};
use crate::process::git;

/// A thread's directory, and how its worktree was made if that was again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkout {
    /// The directory the thread works in.
    pub cwd: PathBuf,
    /// Set when the thread's earlier worktree was removed and this call made it again.
    pub recreated: Option<Recreated>,
}

/// Where a thread's worktree made again got its branch from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recreated {
    /// The remote still had the branch: `branch` is at `remote_ref`, such as `origin/fix/custom-name`.
    FromRemote { branch: String, remote_ref: String },
    /// The remote did not have the branch (`remote_missing` names it, none when there is no remote): `branch` starts
    /// at `start_ref`, where the ant's `worktree_base` says, then at `commit` (abbreviated). `wanted` is the branch
    /// the remote lacked, which is not `branch` when that was checked out elsewhere. `was_detached`: the earlier
    /// worktree had a detached `HEAD`, so `branch` is the thread's own.
    FromBase {
        branch: String,
        wanted: String,
        base: Base,
        start_ref: String,
        commit: String,
        remote_missing: Option<String>,
        was_detached: bool,
    },
    /// The local branch is checked out as it is. `remote` names the remote-tracking branch compared after a fetch,
    /// or the remote itself when the fetch failed. With no remote, the notice names `worktree_base`.
    FromLocal { branch: String, remote: Option<String> },
}

impl Recreated {
    /// The `[ants]` line the thread's first prompt after the worktree was made again opens with.
    pub fn line(&self) -> String {
        const EARLIER: &str = "[ants] This thread's earlier worktree";
        match self {
            Self::FromRemote { branch, remote_ref } => {
                format!("{EARLIER} was removed and recreated on branch {branch} from {remote_ref}.")
            }
            Self::FromBase { branch, was_detached: true, .. } => {
                format!("{EARLIER} (detached HEAD) was removed and recreated on branch {branch} from {}.", self.base())
            }
            Self::FromBase { branch, wanted, remote_missing: Some(remote), .. } => {
                format!(
                    "{EARLIER} was removed and recreated on branch {branch} from {} ({remote} no longer had \
                     {wanted}).",
                    self.base()
                )
            }
            Self::FromBase { branch, remote_missing: None, .. } => {
                format!("{EARLIER} was removed and recreated on branch {branch} from {}.", self.base())
            }
            Self::FromLocal { branch, remote } => {
                let lacking = remote.as_deref().unwrap_or("worktree_base");
                format!(
                    "{EARLIER} was removed and recreated on branch {branch}, which holds commits {lacking} lacks, as \
                     it was."
                )
            }
        }
    }

    /// Where a branch made from `worktree_base` started, and the commit it was at: such as `worktree_base: origin/main
    /// at 10cc108e`, saying so when the remote's default branch was wanted but `HEAD` taken.
    fn base(&self) -> String {
        let Self::FromBase { base, start_ref, commit, .. } = self else { return String::new() };
        let fallback = if *base == Base::Upstream && start_ref == "HEAD" {
            ", the remote's default branch unavailable"
        } else {
            ""
        };
        format!("worktree_base: {start_ref} at {commit}{fallback}")
    }
}

/// The branch a worktree is made on.
struct Placed {
    branch: String,
    /// Checked out as the repository had it, with commits the commit it would start at lacks.
    local: bool,
}

impl Worktrees {
    /// Note that the worktree `was` of `thread` was removed without a record, as by hand, so it is made again on the
    /// thread's own branch. Nothing when `was` is not in the thread's worktree, or the worktree is there.
    pub(crate) fn gone(&self, thread: &ThreadId, was: &Path) {
        let path = self.path(thread);
        if was.starts_with(&path) && !path.join(".git").is_file() && self.state.removed(thread).is_none() {
            let removed = Removed { branch: self.branch(thread), detached: false, removed_at: Utc::now() };
            self.state.record_removed(thread, removed);
        }
    }

    /// Make the thread's worktree at `path` again, as `removed` says it was: on its branch from the remote while that
    /// has it, else from where `worktree_base` says. Held alone under [`Worktrees::changing`] by the caller.
    pub(super) async fn recreate(&self, thread: &ThreadId, path: &Path, removed: &Removed) -> Result<Recreated> {
        let wanted = if removed.detached || !is_branch_name(&self.repo, &removed.branch).await {
            self.branch(thread)
        } else {
            removed.branch.clone()
        };
        let mut remote_missing = None;
        if let Some(remote) = self.remote().await.filter(|remote| !remote.starts_with('-')) {
            match self.fetch_branch(&remote, &wanted).await {
                Ok(()) => return self.recreate_from_remote(thread, path, &wanted, &remote).await,
                Err(e) => {
                    tracing::info!(
                        %thread, branch = wanted, remote, error = format!("{e:#}"),
                        "the remote has no branch to make the thread's worktree again from"
                    );
                    remote_missing = Some(remote);
                }
            }
        }
        // Fetched before the repository is taken, as for a new thread.
        let start = self.start(thread).await;
        let verify = format!("{start}^{{commit}}");
        let commit = git(&self.repo, ["rev-parse", "--verify", "--end-of-options", &verify]).await?;
        let commit = commit.trim();
        let short = git(&self.repo, ["rev-parse", "--short=8", "--verify", "--end-of-options", commit]).await?;
        let placed = self.place(thread, path, &wanted, commit, &[commit, "--remotes"]).await?;
        Ok(match placed {
            Placed { local: true, branch } => Recreated::FromLocal { branch, remote: remote_missing },
            Placed { branch, .. } => Recreated::FromBase {
                branch,
                wanted,
                base: self.base,
                start_ref: shorten(&start).to_owned(),
                commit: short.trim().to_owned(),
                remote_missing,
                was_detached: removed.detached,
            },
        })
    }

    async fn recreate_from_remote(
        &self,
        thread: &ThreadId,
        path: &Path,
        wanted: &str,
        remote: &str,
    ) -> Result<Recreated> {
        let remote_ref = format!("refs/remotes/{remote}/{wanted}");
        let placed = self.place(thread, path, wanted, &remote_ref, &[&remote_ref]).await?;
        let remote_ref = shorten(&remote_ref).to_owned();
        Ok(match placed {
            Placed { local: true, branch } => Recreated::FromLocal { branch, remote: Some(remote_ref) },
            Placed { branch, .. } => Recreated::FromRemote { branch, remote_ref },
        })
    }

    /// Fetch `branch` of `remote` to its remote-tracking ref, which fails when the remote has no such branch.
    async fn fetch_branch(&self, remote: &str, branch: &str) -> Result<()> {
        let _fetching = self.repository.fetching.lock().await;
        let spec = format!("+refs/heads/{branch}:refs/remotes/{remote}/{branch}");
        self.git_env.git(&self.repo, ["fetch", "--quiet", "--no-tags", remote, &spec], FETCH_TIMEOUT).await.map(drop)
    }

    /// Make the worktree at `path` on `wanted`, started at `start` when the branch is not there. A branch there is
    /// reset to `start` when it holds no commit outside `not` (what its commits are counted against), else checked out
    /// as it is. The thread's own branch instead when `wanted` is checked out in another worktree.
    async fn place(&self, thread: &ThreadId, path: &Path, wanted: &str, start: &str, not: &[&str]) -> Result<Placed> {
        let own = self.branch(thread);
        let mut branch = wanted.to_owned();
        if self.checked_out_elsewhere(&branch, path).await {
            tracing::info!(%thread, %branch, %own, "the branch is checked out in another worktree");
            branch = own.clone();
            if self.checked_out_elsewhere(&branch, path).await {
                bail!("branch {branch} is checked out in another worktree");
            }
        }
        if !self.has_branch(&branch).await {
            self.add_on(thread, path, &branch, Some(start)).await?;
            return Ok(Placed { branch, local: false });
        }
        let tip = format!("refs/heads/{branch}");
        let outside = git(&self.repo, ["rev-list", "--count", &tip, "--not"].into_iter().chain(not.iter().copied()))
            .await?
            .trim()
            .parse::<usize>()
            .context("counting commits")?;
        if outside == 0 {
            let commit =
                git(&self.repo, ["rev-parse", "--verify", "--end-of-options", &format!("{start}^{{commit}}")]).await?;
            let _alone = self.repository.changes.alone().await;
            git(&self.repo, ["update-ref", &tip, commit.trim()]).await?;
        }
        self.add_on(thread, path, &branch, None).await?;
        Ok(Placed { branch, local: outside > 0 })
    }

    /// Whether `branch` is checked out in a worktree that is there, other than the one at `path`.
    async fn checked_out_elsewhere(&self, branch: &str, path: &Path) -> bool {
        let Ok(list) = git(&self.repo, ["worktree", "list", "--porcelain"]).await else { return false };
        let here = path.parent().and_then(|dir| dir.canonicalize().ok()).zip(path.file_name()).map(|(d, n)| d.join(n));
        let wanted = format!("branch refs/heads/{branch}");
        list.split("\n\n").any(|entry| {
            let at = entry.lines().find_map(|line| line.strip_prefix("worktree ")).map(Path::new);
            entry.lines().any(|line| line == wanted)
                && !entry.lines().any(|line| line.starts_with("prunable"))
                && at.is_some_and(|at| at.exists() && Some(at) != here.as_deref())
        })
    }
}

/// Whether `name` is a branch name git takes, as written in a state file that may not have been.
async fn is_branch_name(repo: &Path, name: &str) -> bool {
    !name.starts_with('-') && git(repo, ["check-ref-format", &format!("refs/heads/{name}")]).await.is_ok()
}

#[cfg(test)]
mod tests;
