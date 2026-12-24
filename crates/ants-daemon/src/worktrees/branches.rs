//! The branches of an ant's threads: the commits they hold, where a new one starts, the remote they are pushed to and
//! what they are described with.

use std::time::{Duration, Instant};

use ants_proto::ThreadId;
use anyhow::{Context as _, Result, bail};

use super::{Base, FETCH_TIMEOUT, Worktrees};
use crate::process::{git, run_with_input};

/// A thread's branch holding commits not in the repository's `HEAD`, nor in the default remote's default branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Branch {
    pub thread: ThreadId,
    pub name: String,
    pub commits: usize,
    /// The default remote's default branch the commits are not in either, such as `origin/main`, when there is one.
    pub upstream: Option<String>,
}

impl Branch {
    /// How many commits the branch holds that neither the repository's `HEAD` nor the default remote's default branch
    /// does, in words.
    pub fn commits_text(&self) -> String {
        match self.commits {
            1 => "1 commit".to_owned(),
            n => format!("{n} commits"),
        }
    }

    /// The `[ants]` line a reply ends with when its thread's branch holds commits ([`Branch::held_in`] reads it).
    pub fn holds_line(&self) -> String {
        format!("[ants] Branch {} holds {} not in {}.", self.name, self.commits_text(), self.outside())
    }

    /// The branch the last [`Branch::holds_line`] of `text` names.
    pub fn held_in(text: &str) -> Option<&str> {
        text.lines().rev().find_map(|line| {
            let (name, _) = line.strip_prefix("[ants] Branch ")?.split_once(" holds ")?;
            (!name.is_empty() && !name.contains(char::is_whitespace)).then_some(name)
        })
    }

    /// The `[ants]` line telling a prompt in another checkout that the work so far is on the branch, to merge.
    pub fn work_so_far(&self) -> String {
        format!(
            "[ants] The work so far is on branch {}, {} not in {}: this thread works in a checkout of its own, so \
             merge {} to build on it.",
            self.name,
            self.commits_text(),
            self.outside(),
            self.name
        )
    }

    /// What the commits are not in, in words.
    pub fn outside(&self) -> String {
        match &self.upstream {
            Some(upstream) => format!("the repository's HEAD or {upstream}"),
            None => "the repository's HEAD".to_owned(),
        }
    }
}

impl Worktrees {
    /// The threads of the ant whose branch the daemon created and still exists.
    pub(super) async fn branched(&self) -> Vec<ThreadId> {
        let prefix = format!("refs/ants-worktree-ownership/{}/", self.ant);
        let refs = match git(&self.repo, ["for-each-ref", "--format=%(refname)", &prefix]).await {
            Ok(refs) => refs,
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "finding the ant's owned worktree branches");
                return Vec::new();
            }
        };
        let mut threads = Vec::new();
        for name in refs.lines() {
            let Some(thread) = name.strip_prefix(&prefix).and_then(|name| name.parse::<ThreadId>().ok()) else {
                continue;
            };
            match empty_checkout(&self.path(&thread)) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::warn!(%thread, error = format!("{e:#}"), "checking whether the thread's checkout is empty");
                    continue;
                }
            }
            let branch = self.branch(&thread);
            if !self.has_branch(&branch).await {
                continue;
            }
            match self.owns_branch(&branch).await {
                Ok(true) => threads.push(thread),
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(%thread, %branch, error = format!("{e:#}"), "checking worktree branch ownership");
                }
            }
        }
        threads
    }

    /// The private ref proving which branch the daemon created for this exact thread, not a task's hand-named branch.
    fn ownership_ref(&self, branch: &str) -> Option<String> {
        let prefix = format!("ants/{}/", self.ant);
        let suffix = branch.strip_prefix(&prefix)?;
        suffix.parse::<ThreadId>().ok()?;
        Some(format!("refs/ants-worktree-ownership/{}/{}", self.ant, suffix))
    }

    fn creation_message(branch: &str) -> String {
        format!("ants worktree: {branch}")
    }

    /// Record ownership before Git can create the branch, then create it exclusively with a recognizable reflog.
    /// The latter distinguishes a branch another Git created in between, or deleted and recreated by hand.
    pub(super) async fn create_owned_branch(
        &self,
        branch: &str,
        start: &str,
        observed: &mut Option<String>,
    ) -> Result<()> {
        let owned = self.ownership_ref(branch).context("not a thread's own branch")?;
        let commit =
            git(&self.repo, ["rev-parse", "--verify", "--end-of-options", &format!("{start}^{{commit}}")]).await?;
        // A retry only creates again when the branch is gone; its new start supersedes the earlier observation.
        *observed = Some(commit.trim().to_owned());
        let full = format!("refs/heads/{branch}");
        let mut no_hooks = std::ffi::OsString::from("core.hooksPath=");
        no_hooks.push(self.common.join("ants-worktree-no-hooks"));
        let args = [
            "-c".as_ref(),
            no_hooks.as_os_str(),
            "update-ref".as_ref(),
            "--no-deref".as_ref(),
            owned.as_ref(),
            commit.trim().as_ref(),
        ];
        self.git_env.git(&self.repo, args, self.add_timeout).await?;
        let input = format!("start\ncreate {full} {}\nprepare\ncommit\n", commit.trim());
        run_with_input(
            "git",
            &self.repo,
            [
                "-c",
                "core.logAllRefUpdates=always",
                "update-ref",
                "--no-deref",
                "-m",
                &Self::creation_message(branch),
                "--stdin",
            ],
            &self.git_env.remote(),
            Some(self.add_timeout),
            input.as_bytes(),
        )
        .await
        .map(drop)
    }

    /// An old private ref alone does not claim a hand-recreated branch. If its reflog cannot prove creation, keep it.
    pub(super) async fn owns_branch(&self, branch: &str) -> Result<bool> {
        let Some(owned) = self.ownership_ref(branch) else { return Ok(false) };
        let refs = git(&self.repo, ["for-each-ref", "--format=%(refname)", &owned]).await?;
        if !refs.lines().any(|name| name == owned) {
            return Ok(false);
        }
        let full = format!("refs/heads/{branch}");
        let log = git(&self.repo, ["reflog", "show", "--format=%gs", &full]).await;
        match log {
            Ok(log) => Ok(log.lines().last() == Some(Self::creation_message(branch).as_str())),
            Err(e) => {
                tracing::warn!(%branch, error = format!("{e:#}"), "keeping a worktree branch whose creation cannot be proven");
                Ok(false)
            }
        }
    }

    /// The thread's branch, when it holds commits not in the repository's `HEAD`, nor in the default remote's default
    /// branch as last fetched. None too when git fails, as when the branch does not exist.
    pub async fn ahead(&self, thread: &ThreadId) -> Option<Branch> {
        match self.count(thread).await {
            Ok(branch) => Some(branch).filter(|b| b.commits > 0),
            Err(e) => {
                tracing::debug!(%thread, error = format!("{e:#}"), "counting the commits of the thread's branch");
                None
            }
        }
    }

    /// The thread's branch, with how many commits it holds that are not in the repository's `HEAD`, nor in the default
    /// remote's default branch as last fetched.
    pub(super) async fn count(&self, thread: &ThreadId) -> Result<Branch> {
        let name = self.branch(thread);
        // Whatever the base, a thread may have moved its branch onto the remote's default branch, which the
        // repository's `HEAD` may lag far behind: its commits are merged, not the thread's.
        let upstream = match self.remote().await {
            Some(remote) => self.upstream(&remote).await,
            None => None,
        };
        let tip = format!("refs/heads/{name}");
        let args = ["rev-list", "--count", &tip, "--not", "HEAD"].into_iter().chain(upstream.as_deref());
        let commits = git(&self.repo, args).await?.trim().parse().context("counting commits")?;
        let upstream = upstream.map(|u| shorten(&u).to_owned());
        Ok(Branch { thread: thread.clone(), name, commits, upstream })
    }

    /// The thread's branch as an attempt at a task records it: its name, and whether it holds commits its remote
    /// lacks, in none of the default remote's branches as last fetched (with no remote, commits not in the
    /// repository's `HEAD`). None when the thread has no branch, or git fails.
    pub async fn attempt_branch(&self, thread: &ThreadId) -> Option<ants_proto::Branch> {
        let name = self.branch(thread);
        let tip = format!("refs/heads/{name}");
        git(&self.repo, ["rev-parse", "--verify", "--quiet", &tip]).await.ok()?;
        let not = match self.remote().await {
            Some(remote) => format!("--remotes={remote}"),
            None => "HEAD".to_owned(),
        };
        let counted = git(&self.repo, ["rev-list", "--count", &tip, "--not", &not]).await;
        match counted.context("counting commits").and_then(|c| c.trim().parse::<usize>().context("counting commits")) {
            Ok(commits) => Some(ants_proto::Branch { name, unpushed: commits > 0 }),
            Err(e) => {
                tracing::debug!(%thread, error = format!("{e:#}"), "counting the commits the thread's remote lacks");
                None
            }
        }
    }

    /// The repository's default remote: the remote of the current branch's upstream, else `origin` when there is one.
    pub async fn remote(&self) -> Option<String> {
        if let Ok(current) = git(&self.repo, ["symbolic-ref", "--quiet", "--short", "HEAD"]).await
            && let Ok(remote) = git(&self.repo, ["config", "--get", &format!("branch.{}.remote", current.trim())]).await
            && !matches!(remote.trim(), "" | ".")
        {
            return Some(remote.trim().to_owned());
        }
        let remotes = git(&self.repo, ["remote"]).await.ok()?;
        remotes.lines().any(|r| r == "origin").then(|| "origin".to_owned())
    }

    /// The default branch of `remote` as last fetched, its `HEAD`, else the upstream of the current branch, as a full
    /// ref name such as `refs/remotes/origin/main`.
    async fn upstream(&self, remote: &str) -> Option<String> {
        for name in [format!("refs/remotes/{remote}/HEAD"), "@{upstream}".to_owned()] {
            if let Ok(full) = git(&self.repo, ["rev-parse", "--verify", "--quiet", "--symbolic-full-name", &name]).await
                && !full.trim().is_empty()
            {
                return Some(full.trim().to_owned());
            }
        }
        None
    }

    /// The remote's default branch, never the upstream of the feature branch checked out in the shared workdir.
    async fn remote_head(&self, remote: &str) -> Option<String> {
        let name = format!("refs/remotes/{remote}/HEAD");
        let full = git(&self.repo, ["rev-parse", "--verify", "--quiet", "--symbolic-full-name", &name]).await.ok()?;
        (!full.trim().is_empty()).then(|| full.trim().to_owned())
    }

    /// Where a new branch starts: `HEAD`, or with [`Base::Upstream`] the default branch of the default remote once
    /// fetched, else `HEAD` with a warning.
    pub(super) async fn start(&self, thread: &ThreadId) -> String {
        if self.base == Base::Head {
            return "HEAD".to_owned();
        }
        let Some(remote) = self.remote().await else {
            tracing::info!(%thread, "starting the thread's branch from HEAD: the repository has no default remote");
            return "HEAD".to_owned();
        };
        match self.fetched_upstream(&remote).await {
            Ok(upstream) => {
                tracing::info!(%thread, %upstream, "starting the thread's branch from the remote's default branch");
                upstream
            }
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "starting the thread's branch from HEAD instead");
                "HEAD".to_owned()
            }
        }
    }

    /// The default branch of the default remote, once fetched.
    pub(super) async fn fetched_upstream(&self, remote: &str) -> Result<String> {
        let requested = Instant::now();
        let mut fetching = self.repository.fetching.lock().await;
        if let Some(result) = fetching.since(remote, &self.git_env, requested) {
            return result.map_err(anyhow::Error::msg);
        }
        let fetch = ["fetch", "--quiet", "--no-tags", remote];
        let result = async {
            self.git_env.git(&self.repo, fetch, FETCH_TIMEOUT).await?;
            self.remote_head(remote)
                .await
                .with_context(|| format!("remote {remote} has no HEAD (git remote set-head {remote} --auto)"))
        }
        .await
        .map_err(|e| format!("{e:#}"));
        fetching.record(remote, &self.git_env, result.clone());
        result.map_err(anyhow::Error::msg)
    }

    /// Whether `branch` is at the commit `remote` had it at when last pushed or fetched.
    pub async fn pushed(&self, branch: &Branch, remote: &str) -> bool {
        let tip = |name: String| async move { git(&self.repo, ["rev-parse", "--verify", "--quiet", &name]).await.ok() };
        let local = tip(format!("refs/heads/{}", branch.name)).await;
        local.is_some() && local == tip(format!("refs/remotes/{remote}/{}", branch.name)).await
    }

    /// Push `branch` to `remote` (`git push <remote> <branch>`), prompting for no credentials and failing after
    /// `timeout`.
    pub async fn push(&self, branch: &Branch, remote: &str, timeout: Duration) -> Result<()> {
        self.git_env.git(&self.repo, ["push", "--quiet", remote, &branch.name], timeout).await.map(drop)
    }

    /// What the thread's branch was described with ([`Worktrees::describe`]), if anything.
    pub async fn description(&self, thread: &ThreadId) -> Option<String> {
        let key = format!("branch.{}.description", self.branch(thread));
        let description = git(&self.repo, ["config", "--get", &key]).await.ok()?;
        Some(description.trim().to_owned()).filter(|d| !d.is_empty())
    }

    /// Describe the thread's branch with `text` (`branch.<branch>.description`), unless it has a description already or
    /// does not exist.
    pub async fn describe(&self, thread: &ThreadId, text: &str) -> Result<()> {
        let branch = self.branch(thread);
        if self.description(thread).await.is_some() || !self.has_branch(&branch).await {
            return Ok(());
        }
        let _alone = self.repository.changes.alone().await;
        git(&self.repo, ["config", &format!("branch.{branch}.description"), text]).await.map(drop)
    }

    pub(super) async fn has_branch(&self, branch: &str) -> bool {
        git(&self.repo, ["rev-parse", "--verify", "--quiet", &format!("refs/heads/{branch}")]).await.is_ok()
    }

    /// The exact tip, if present; an inspection error is not absence.
    pub(super) async fn branch_ref_tip(&self, branch: &str) -> Result<Option<String>> {
        let full = format!("refs/heads/{branch}");
        let refs = git(&self.repo, ["for-each-ref", "--format=%(refname) %(objectname)", &full]).await?;
        Ok(refs.lines().find_map(|line| {
            let (name, tip) = line.split_once(' ')?;
            (name == full).then(|| tip.to_owned())
        }))
    }

    /// Delete `branch`, whatever commits it holds, with its reflog, config (its description) and ownership, unless the
    /// repository's `HEAD` is on it. Callers that protect linked checkout claims check them separately before deletion.
    /// An orphan or failed add may have advanced since its tip was observed.
    pub(super) async fn delete_branch_at(&self, branch: &str, expected: Option<&str>) -> Result<()> {
        let full = format!("refs/heads/{branch}");
        if git(&self.repo, ["symbolic-ref", "--quiet", "HEAD"]).await.is_ok_and(|head| head.trim() == full) {
            bail!("branch {branch} is checked out at {}", self.repo.display());
        }
        if let Some(owned) = self.ownership_ref(branch) {
            let old = expected.map_or_else(String::new, |old| format!(" {old}"));
            let input = format!("start\ndelete {full}{old}\ndelete {owned}\nprepare\ncommit\n");
            run_with_input("git", &self.repo, ["update-ref", "--no-deref", "--stdin"], &[], None, input.as_bytes())
                .await?;
        } else {
            let args = ["update-ref", "--no-deref", "-d", &full].into_iter().chain(expected);
            git(&self.repo, args).await?;
        }
        // Fails when the branch has no config.
        let _ = git(&self.repo, ["config", "--remove-section", &format!("branch.{branch}")]).await;
        Ok(())
    }
}

/// An absent or empty checkout can be left when a daemon dies between branch creation and registration.
pub(super) fn empty_checkout(path: &std::path::Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(meta.is_dir(), "not a checkout directory: {}", path.display());
            let mut entries = std::fs::read_dir(path)?;
            match entries.next().transpose()? {
                Some(_) => Ok(false),
                None => Ok(true),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// `ref_name` without its `refs/remotes/` or `refs/heads/` prefix, as git shows it.
pub(super) fn shorten(ref_name: &str) -> &str {
    ref_name.strip_prefix("refs/remotes/").or_else(|| ref_name.strip_prefix("refs/heads/")).unwrap_or(ref_name)
}
