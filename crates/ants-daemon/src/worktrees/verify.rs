//! Whether removing a thread's worktree would lose anything, and its removal when nothing would be lost.
//!
//! A worktree passes only when every check succeeds unambiguously; any read that fails, a fetch, a status, a trail, a
//! comparison, keeps it, with the reason ([`Verdict::Kept`]). The checks:
//!
//! 1. It is a worktree registered with the repository, not locked, not a directory left by anything else. One whose
//!    making was cut short, locked as `initializing`, has no work in it. If its registration disappeared, require
//!    an exact copy of the thread branch, including a check for extra files even under ignored paths.
//! 2. No merge, rebase, cherry-pick, revert or bisect is in progress, and `git status` shows nothing modified, staged
//!    or untracked but ignored files, which go with the worktree (`target/`).
//! 3. Every commit of its tips is accounted for: the commit its `HEAD` is on, and the thread's own branch when that
//!    differs. A commit is accounted for when a remote just fetched ([`Worktrees::fetch_remotes`]) holds it, or, with no
//!    remote at all, the repository's `HEAD` does; or a pull request of the thread's task merged it: the merge commit is
//!    on a fetched remote and the tip is in the head the pull request merged, so a commit made after the merge is not.
//!    Where the task records no merge, the saved trail `pr-blocked` is asked, as a wait on a pull request asks it, and
//!    what it finds is kept in the state file, a merged pull request never changing.
//!
//! The removal ([`Worktrees::remove_verified`]) checks the worktree again under the worktree lock, as work may have
//! come since, and refuses when any tip is not one verified. It removes the worktree and the thread's own branch,
//! never another branch the worktree was on, and notes in the state file what makes the worktree again.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ants_proto::{Link, MergedPull, Task, ThreadId};
use chrono::Utc;

use super::state::{MergedPr, Removed};
use super::{FETCH_TIMEOUT, Worktrees};
use crate::process::{LOCAL_GIT, exit_code, run, run_with_input};
use crate::sense::TrailChecks;
use crate::tasks::waits::checker::pull_request::{PullRef, Seen, State, TRAIL};
use crate::tasks::waits::checker::{has_token, run_trail};

/// Longest `git status` of one worktree may take.
const STATUS_TIMEOUT: Duration = Duration::from_secs(300);

/// What a registration's `locked` file holds while a worktree is being made.
const INITIALIZING: &str = "initializing";

/// The remote names and immutable tips reported by successful fetches for one owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched(Remotes);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Remotes {
    /// Git could not list the remotes.
    Unknown(String),
    /// The repository has no remote.
    None,
    /// Tracking refs can be stale or replaced by a later fetch for a different owner. `failed`: each remote whose
    /// fetch failed, with Git's error.
    Some { names: Vec<String>, tips: Arc<[String]>, failed: Vec<(String, String)> },
}

impl Fetched {
    /// The remotes fetched, none when there are none to fetch from or none could be.
    pub fn remotes(&self) -> &[String] {
        match &self.0 {
            Remotes::Some { names, .. } => names,
            _ => &[],
        }
    }
}

/// Porcelain prints flag, old ID, new ID and destination. A fast-forward flag is a space.
/// Only take branch updates, including unchanged branches reported by --verbose.
fn fetched_tip(line: &str) -> Option<&str> {
    let (flag, fields) = line.split_at_checked(1)?;
    let (_, fields) = fields.strip_prefix(' ')?.split_once(' ')?;
    let (new, destination) = fields.split_once(' ')?;
    (matches!(flag, " " | "*" | "+" | "=")
        && destination.starts_with("refs/remotes/")
        && matches!(new.len(), 40 | 64)
        && new.bytes().all(|b| b.is_ascii_hexdigit())
        && new.bytes().any(|b| b != b'0'))
    .then_some(new)
}

/// What checking a pull request through the saved trail `pr-blocked` takes of the daemon: what the wait on a pull
/// request takes ([`crate::tasks::waits::checker::Remote`]), and the ant's workdir and environment.
#[derive(Clone, Default)]
pub(crate) struct PrChecks {
    /// What runs saved trails; none where the bus keeps no runs.
    pub trails: Option<Arc<dyn TrailChecks>>,
    pub workdir: PathBuf,
    pub env: BTreeMap<String, String>,
    /// The ant's tool allow rules, which the trail's reads run under.
    pub allow: Vec<String>,
    /// Whether the ant's harness runs its tools unasked: then so do the reads, but for a task of untrusted origin.
    pub unasked: bool,
}

/// What a worktree is checked against beyond its own repository.
pub(crate) struct Evidence<'a> {
    /// The remotes of its repository, fetched for this check.
    pub fetched: &'a Fetched,
    /// The thread's task, whose pull requests may hold the commits the remotes lack. None for a thread with none.
    pub task: Option<&'a Task>,
    /// How a pull request the task does not record merged is checked; none leaves it unproven.
    pub checks: Option<&'a PrChecks>,
}

/// What checking a worktree found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing would be lost by removing it.
    Safe(Verified),
    /// Removing it could lose work, or that could not be told: why.
    Kept(String),
}

/// What was checked of a worktree nothing would be lost by removing: the commits its removal is allowed to drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    tips: Vec<Tip>,
    kind: Kind,
}

/// What a removal did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Removed,
    /// Kept, and why: work came since it was checked, or the check no longer holds.
    Kept(String),
}

/// A commit a worktree holds work on, and how it is told.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Tip {
    label: String,
    sha: String,
}

/// What the checks of a worktree that need no remote found.
#[derive(Debug)]
struct Local {
    tips: Vec<Tip>,
    /// The branch its `HEAD` is on, none when detached or on none with a commit.
    branch: Option<String>,
    detached: bool,
    kind: Kind,
}

/// Require the same removal procedure at both inspections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Registered,
    Orphan,
    CutShort,
}

/// How a directory in the worktrees is registered.
enum Registration {
    Registered(PathBuf),
    Orphan,
    CutShort,
}

impl Worktrees {
    /// Fetch every remote of the repository with `git fetch --prune`, one at a time, never while another fetch of the
    /// repository goes on. A remote whose fetch fails is no source of proof, its branches possibly as the remote no
    /// longer has them.
    pub async fn fetch_remotes(&self) -> Fetched {
        self.fetch_remotes_with(None, &mut HashSet::new()).await
    }

    pub(super) async fn fetch_remotes_with(
        &self,
        env: Option<&BTreeMap<String, String>>,
        warned: &mut HashSet<String>,
    ) -> Fetched {
        let mut env: Vec<_> = env.into_iter().flatten().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        env.push(("GIT_TERMINAL_PROMPT", "0"));
        let remotes = match run("git", &self.repo, ["remote"], &env, None).await {
            Ok(out) => out.lines().map(str::trim).filter(|r| !r.is_empty()).map(str::to_owned).collect::<Vec<_>>(),
            Err(e) => return Fetched(Remotes::Unknown(format!("{e:#}"))),
        };
        if remotes.is_empty() {
            return Fetched(Remotes::None);
        }
        let _fetching = self.repository.fetching.lock().await;
        let mut names = Vec::new();
        let mut tips = Vec::new();
        let mut failed = Vec::new();
        for remote in remotes {
            let error = if remote.starts_with('-') {
                "not a name git fetches".to_owned()
            } else {
                let args = ["fetch", "--prune", "--porcelain", "--verbose", "--no-tags", &remote];
                match run("git", &self.repo, args, &env, Some(FETCH_TIMEOUT)).await {
                    Ok(output) => {
                        tips.extend(output.lines().filter_map(fetched_tip).map(str::to_owned));
                        names.push(remote);
                        continue;
                    }
                    Err(e) => format!("{e:#}"),
                }
            };
            if warned.insert(remote.clone()) {
                tracing::warn!(repo = %self.common().display(), remote, error, "fetching a remote to check worktrees");
            }
            failed.push((remote, error));
        }
        tips.sort_unstable();
        tips.dedup();
        Fetched(Remotes::Some { names, tips: tips.into(), failed })
    }

    /// Whether nothing would be lost by removing the thread's worktree, as its repository, `evidence` and, for a pull
    /// request, the saved trail `pr-blocked` tell. Takes no lock: it may take long, and the removal checks again.
    pub(crate) async fn verify(&self, thread: &ThreadId, evidence: &Evidence<'_>) -> Verdict {
        let local = match self.inspect(thread).await {
            Ok(local) => local,
            Err(why) => return Verdict::Kept(why),
        };
        if local.kind == Kind::Orphan && matches!(evidence.fetched.0, Remotes::None) {
            return Verdict::Kept("cannot verify an unregistered checkout without a remote".to_owned());
        }
        let mut proofs = Proofs::default();
        let mut lost = Vec::new();
        for tip in &local.tips {
            match self.unpushed(evidence.fetched, tip).await {
                Ok(0) => {}
                Ok(n) => lost.extend(self.accounted(evidence, tip, n, &mut proofs).await.err()),
                Err(why) => lost.push(why),
            }
        }
        if lost.is_empty() {
            Verdict::Safe(Verified { tips: local.tips, kind: local.kind })
        } else {
            Verdict::Kept(lost.join("; "))
        }
    }

    /// Remove the thread's worktree and its own branch, which `verified` says nothing would be lost by, once it is
    /// checked again under the worktree lock and `idle` tells nothing began on the thread since. `guard` is checked
    /// under both locks immediately before deleting. The branch its `HEAD` was on, if another, stays, noted with the
    /// removal for making the worktree again.
    pub(crate) async fn remove_verified(
        &self,
        thread: &ThreadId,
        verified: &Verified,
        idle: impl AsyncFnOnce(&ThreadId) -> bool,
        guard: impl AsyncFnOnce(&Path) -> Result<(), String>,
    ) -> anyhow::Result<Outcome> {
        let _changing = self.changing.alone().await;
        if !idle(thread).await {
            return Ok(Outcome::Kept("work began on the thread".to_owned()));
        }
        // A pruned checkout can be registered again while waiting for other worktree changes.
        let mut alone = None;
        if verified.kind == Kind::Orphan {
            alone = Some(self.repository.changes.alone().await);
        }
        let local = match self.inspect(thread).await {
            Ok(local) => local,
            Err(why) => return Ok(Outcome::Kept(why)),
        };
        let known = |tip: &Tip| verified.tips.iter().any(|v| v.sha == tip.sha);
        if local.kind != verified.kind || !local.tips.iter().all(known) {
            return Ok(Outcome::Kept("its commits changed since they were checked".to_owned()));
        }
        let path = self.path(thread);
        let _alone = match alone {
            Some(guard) => guard,
            None => self.repository.changes.alone().await,
        };
        let own = self.branch(thread);
        if local.kind != Kind::CutShort {
            let branch = local.branch.clone().filter(|_| !local.detached).unwrap_or_else(|| own.clone());
            self.state.record_removed(thread, Removed { branch, detached: local.detached, removed_at: Utc::now() });
            self.state.save_or_warn().await;
        }
        if let Err(why) = guard(&path).await {
            if local.kind != Kind::CutShort {
                self.state.forget_removed(thread);
                self.state.save_or_warn().await;
            }
            return Ok(Outcome::Kept(why));
        }
        let result = if local.kind == Kind::Orphan {
            std::fs::remove_dir_all(&path).map_err(anyhow::Error::from)
        } else {
            self.unlink(thread, &path).await
        };
        if let Err(e) = result {
            self.state.forget_removed(thread);
            self.state.save_or_warn().await;
            return Err(e);
        }
        let expected = (local.kind == Kind::Orphan).then(|| local.tips[0].sha.as_str());
        if self.has_branch(&own).await {
            let deletion = async {
                self.branch_unclaimed(&path, &own).await?;
                self.delete_branch_at(&own, expected).await
            };
            if let Err(e) = deletion.await {
                tracing::info!(%thread, branch = own, error = format!("{e:#}"), "keeping the removed worktree's branch");
            }
        }
        tracing::info!(%thread, worktree = %path.display(), "removed the thread's git worktree, nothing being lost");
        Ok(Outcome::Removed)
    }

    /// What the worktree's own directory and repository tell, with no remote: its registration, uncommitted changes and
    /// commit tips. Err: why it is kept.
    async fn inspect(&self, thread: &ThreadId) -> Result<Local, String> {
        let path = self.path(thread);
        let own = self.branch(thread);
        let admin = match self.registration_of(&path)? {
            Registration::CutShort => {
                let tips = self.branch_tip(&own, &format!("branch {own}")).await?.into_iter().collect();
                return Ok(Local { tips, branch: None, detached: false, kind: Kind::CutShort });
            }
            Registration::Orphan => {
                let tip = self
                    .branch_tip(&own, &format!("branch {own}"))
                    .await?
                    .ok_or("missing worktree registration and thread branch")?;
                self.check_orphan(&path, &own, &tip.sha).await.map_err(|e| format!("unregistered checkout: {e:#}"))?;
                return Ok(Local { tips: vec![tip], branch: Some(own), detached: false, kind: Kind::Orphan });
            }
            Registration::Registered(admin) => admin,
        };
        if let Some(what) = in_progress(&admin) {
            return Err(format!("{what} in progress"));
        }
        let args = ["status", "--porcelain=v2", "-z", "--untracked-files=normal", "--ignored=no"];
        let status = run("git", &path, args, &LOCAL_GIT, Some(STATUS_TIMEOUT)).await;
        let status = status.map_err(|e| format!("could not read its status: {e:#}"))?;
        if let Some(changes) = Changes::of(&status) {
            return Err(changes.to_string());
        }
        let cant = |what: &str, e: anyhow::Error| format!("could not read {what}: {e:#}");
        let full = run("git", &path, ["rev-parse", "--symbolic-full-name", "HEAD"], &LOCAL_GIT, None)
            .await
            .map_err(|e| cant("its HEAD", e))?;
        let head =
            run("git", &path, ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"], &LOCAL_GIT, None).await;
        let head = head.map_err(|e| cant("its HEAD commit", e))?.trim().to_owned();
        let branch = full.trim().strip_prefix("refs/heads/").map(str::to_owned);
        let label = match &branch {
            Some(branch) => format!("branch {branch}"),
            None => format!("detached HEAD ({})", &head[..head.len().min(7)]),
        };
        let mut tips = vec![Tip { label, sha: head }];
        let own_tip = self.branch_tip(&own, &format!("branch {own}")).await?;
        tips.extend(own_tip.filter(|own| tips.iter().all(|tip| tip.sha != own.sha)));
        let detached = branch.is_none();
        Ok(Local { tips, branch, detached, kind: Kind::Registered })
    }

    /// The tip of `branch`, none when it does not exist.
    async fn branch_tip(&self, branch: &str, label: &str) -> Result<Option<Tip>, String> {
        if !self.has_branch(branch).await {
            return Ok(None);
        }
        let full = format!("refs/heads/{branch}^{{commit}}");
        let sha = run("git", &self.repo, ["rev-parse", "--verify", "--end-of-options", &full], &LOCAL_GIT, None).await;
        let sha = sha.map_err(|e| format!("could not read {label}: {e:#}"))?;
        Ok(Some(Tip { label: label.to_owned(), sha: sha.trim().to_owned() }))
    }

    /// How the directory `path` is registered with the repository, or why it is kept.
    fn registration_of(&self, path: &Path) -> Result<Registration, String> {
        const NOT: &str = "not a registered git worktree";
        if !std::fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir()) {
            return Err(NOT.to_owned());
        }
        let git_file = path.join(".git");
        match std::fs::symlink_metadata(&git_file) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return if self.cut_short(path) { Ok(Registration::CutShort) } else { Err(NOT.to_owned()) };
            }
            Err(e) => return Err(format!("could not read {}: {e}", git_file.display())),
            Ok(meta) if !meta.is_file() => return Err(NOT.to_owned()),
            Ok(_) => {}
        }
        let text =
            std::fs::read_to_string(&git_file).map_err(|e| format!("could not read {}: {e}", git_file.display()))?;
        let named = text.strip_prefix("gitdir:").ok_or(NOT)?;
        let named = path.join(named.trim());
        if matches!(named.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            && named.parent() == Some(&self.common.join("worktrees"))
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
            && let Some(suffix) = named.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_prefix(name))
            && suffix.bytes().all(|b| b.is_ascii_digit())
        {
            return Ok(Registration::Orphan);
        }
        let admin = named.canonicalize().map_err(|_| NOT.to_owned())?;
        if admin.parent() != Some(&self.common.join("worktrees")) {
            return Err(NOT.to_owned());
        }
        let told = std::fs::read_to_string(admin.join("gitdir")).map_err(|_| NOT.to_owned())?;
        let told = admin.join(told.trim()).canonicalize().ok();
        if told.is_none() || told != git_file.canonicalize().ok() {
            return Err(NOT.to_owned());
        }
        if admin.join("locked").exists() {
            return Err("worktree is locked".to_owned());
        }
        Ok(Registration::Registered(admin))
    }

    /// Whether the directory `path`, with no `.git` file, is a worktree whose making was cut short: a registration of
    /// it locked as git locks one being made.
    fn cut_short(&self, path: &Path) -> bool {
        let Some((name, git_file)) = path.canonicalize().ok().and_then(|dir| {
            let name = dir.file_name()?.to_string_lossy().into_owned();
            Some((name, dir.join(".git")))
        }) else {
            return false;
        };
        let worktrees = self.common.join("worktrees");
        for i in 0.. {
            let admin = worktrees.join(if i == 0 { name.clone() } else { format!("{name}{i}") });
            if !admin.is_dir() {
                return false;
            }
            let tells =
                std::fs::read_to_string(admin.join("gitdir")).is_ok_and(|gitdir| Path::new(gitdir.trim()) == git_file);
            let locked =
                std::fs::read_to_string(admin.join("locked")).is_ok_and(|locked| locked.trim() == INITIALIZING);
            if tells && locked {
                return true;
            }
        }
        false
    }

    /// How many commits of `tip` no fetched remote holds, or with no remote at all, the repository's `HEAD` does not.
    async fn unpushed(&self, fetched: &Fetched, tip: &Tip) -> Result<usize, String> {
        let not: &[String] = match &fetched.0 {
            Remotes::Unknown(e) => return Err(format!("could not list the repository's remotes: {e}")),
            Remotes::None => &["HEAD".to_owned()],
            Remotes::Some { names, failed, .. } if names.is_empty() => {
                let failed: Vec<String> =
                    failed.iter().map(|(remote, error)| format!("{remote} ({})", one_line(error))).collect();
                return Err(format!("could not fetch remote {}", failed.join("; ")));
            }
            Remotes::Some { tips, .. } => tips,
        };
        self.count_not(&tip.sha, not).await.map_err(|e| format!("could not count the commits of {}: {e:#}", tip.label))
    }

    async fn count_not(&self, commit: &str, not: &[String]) -> anyhow::Result<usize> {
        let mut input = String::new();
        for tip in not {
            input.push('^');
            input.push_str(tip);
            input.push('\n');
        }
        let args = ["rev-list", "--count", commit, "--stdin"];
        let count = run_with_input("git", &self.repo, args, &LOCAL_GIT, None, input.as_bytes()).await?;
        Ok(count.trim().parse()?)
    }

    /// Whether the `n` commits of `tip` no remote holds are in a pull request of the thread's task that merged. Err:
    /// what the thread loses, as said of the tip.
    async fn accounted(&self, evidence: &Evidence<'_>, tip: &Tip, n: usize, proofs: &mut Proofs) -> Result<(), String> {
        let commits = plural(n, "commit");
        let Remotes::Some { tips, .. } = &evidence.fetched.0 else {
            return Err(format!("{commits} on {} (repository has no remote)", tip.label));
        };
        let lost = format!("{commits} on {} not on a remote", tip.label);
        let Some(task) = evidence.task else { return Err(lost) };
        let pulls: Vec<(&str, Option<&MergedPull>)> = task
            .links
            .iter()
            .filter_map(|link| match link {
                Link::PullRequest { url, merged, .. } => Some((url.as_str(), merged.as_ref())),
                _ => None,
            })
            .collect();
        if pulls.is_empty() {
            return Err(lost);
        }
        let mut why = Vec::new();
        for (url, recorded) in pulls {
            let merged = match proofs.merged(self, evidence, task.untrusted, url, recorded).await {
                Ok(merged) => merged,
                Err(e) => {
                    why.push(e);
                    continue;
                }
            };
            match self.included(tip, url, &merged, tips).await {
                Ok(()) => return Ok(()),
                Err(e) => why.push(e),
            }
        }
        Err(format!("{lost}; {}", why.join("; ")))
    }

    /// Whether `tip` is in the pull request at `url`, as `merged` says it merged: its head is here, its merge commit is
    /// on a fetched remote, and every commit of `tip` is at or before its head.
    async fn included(&self, tip: &Tip, url: &str, merged: &MergedPull, tips: &[String]) -> Result<(), String> {
        let label = pull_label(url);
        let Some(head) = &merged.head else { return Err(format!("{label} merged, but its head commit is not known")) };
        let known = format!("{head}^{{commit}}");
        if exit_code("git", &self.repo, ["cat-file", "-e", known.as_str()]).await != Some(0) {
            return Err(format!("the head commit of {label} is not in this repository"));
        }
        if let Some(merge) = &merged.merge
            && !matches!(self.count_not(merge, tips).await, Ok(0))
        {
            return Err(format!("the merge commit of {label} is on no fetched remote"));
        }
        let ancestor = ["merge-base", "--is-ancestor", tip.sha.as_str(), head.as_str()];
        match exit_code("git", &self.repo, ancestor).await {
            Some(0) => Ok(()),
            Some(1) => Err(format!("{} holds commits {label} did not merge", tip.label)),
            _ => Err(format!("could not compare {} with {label}", tip.label)),
        }
    }
}

/// The pull requests of a task found merged during one check of a worktree, by URL: asked of the task's record, the
/// state file or the trail once.
#[derive(Default)]
struct Proofs(BTreeMap<String, Result<MergedPull, String>>);

impl Proofs {
    /// The merge of the pull request at `url`, with its head commit, as the task `recorded` it, the state file kept it
    /// or the saved trail `pr-blocked` found it. Err: why it is not known to have merged.
    async fn merged(
        &mut self,
        worktrees: &Worktrees,
        evidence: &Evidence<'_>,
        untrusted: bool,
        url: &str,
        recorded: Option<&MergedPull>,
    ) -> Result<MergedPull, String> {
        if let Some(known) = self.0.get(url) {
            return known.clone();
        }
        let found = Self::find(worktrees, evidence, untrusted, url, recorded).await;
        self.0.insert(url.to_owned(), found.clone());
        found
    }

    async fn find(
        worktrees: &Worktrees,
        evidence: &Evidence<'_>,
        untrusted: bool,
        url: &str,
        recorded: Option<&MergedPull>,
    ) -> Result<MergedPull, String> {
        if let Some(merged) = recorded.filter(|merged| merged.head.is_some()) {
            return Ok(merged.clone());
        }
        if let Some(MergedPr { head: Some(head), merge }) = worktrees.state.merged_pr(url) {
            return Ok(MergedPull { head: Some(head), merge });
        }
        let label = pull_label(url);
        let Some(pull) = PullRef::parse(url) else {
            return Err(format!("{url} is no pull request of GitHub or Forgejo"));
        };
        let Some(checks) = evidence.checks else { return Err(format!("{label} is not known to have merged")) };
        let Some(args) = pull.args(has_token(&checks.env)) else {
            let known = if recorded.is_some() { "told no head commit" } else { "is not recorded on the task" };
            return Err(format!("the merge of {label} on the colony's forge {known}"));
        };
        let Some(trails) = checks.trails.as_deref() else {
            return Err(format!("{label} is not known to have merged: this daemon runs no trails"));
        };
        let context = crate::conditions::Context {
            workdir: &checks.workdir,
            env: &checks.env,
            allow: &checks.allow,
            unasked: checks.unasked && !untrusted,
            items: None,
            now: Utc::now(),
        };
        let seen = match run_trail(trails, TRAIL, args, context).await {
            Ok(result) => Seen::read(&result).map_err(|e| format!("checking {label} failed: {e:#}"))?,
            Err(e) => {
                if trails.saved(TRAIL).await == Ok(false) {
                    return Err(format!("{label} is not known to have merged: no trail {TRAIL} saved"));
                }
                return Err(format!("checking {label} failed: {e:#}"));
            }
        };
        match (seen.state, seen.head) {
            (State::Open, _) => Err(format!("{label} is open")),
            (State::Closed, _) => Err(format!("{label} closed without merging")),
            (State::Merged, None) => Err(format!("{label} merged, but trail {TRAIL} did not report its head commit")),
            (State::Merged, Some(head)) => {
                let merged = MergedPull { head: Some(head.clone()), merge: seen.commit.clone() };
                worktrees.state.record_merged_pr(url, MergedPr { head: Some(head), merge: seen.commit });
                worktrees.state.save_or_warn().await;
                Ok(merged)
            }
        }
    }
}

/// `PR #N` for the pull request at `url`, else the URL.
fn pull_label(url: &str) -> String {
    match PullRef::parse(url).map(|pull| pull.number()) {
        Some(number) => format!("PR #{number}"),
        None => url.to_owned(),
    }
}

/// Git's error on one line, as a reason kept in the state file is shown.
fn one_line(error: &str) -> String {
    error.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn plural(n: usize, what: &str) -> String {
    if n == 1 { format!("1 {what}") } else { format!("{n} {what}s") }
}

/// The operation a worktree's registration `admin` shows in progress.
fn in_progress(admin: &Path) -> Option<&'static str> {
    const MARKERS: [(&str, &str); 7] = [
        ("MERGE_HEAD", "merge"),
        // Git can leave REBASE_HEAD behind after a rebase; only these directories show it is in progress.
        ("rebase-merge", "rebase"),
        ("rebase-apply", "rebase"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
        ("sequencer", "cherry-pick or revert"),
        ("BISECT_LOG", "bisect"),
    ];
    MARKERS.iter().find(|(marker, _)| admin.join(marker).symlink_metadata().is_ok()).map(|(_, what)| *what)
}

/// What `git status --porcelain=v2 -z` found changed.
struct Changes {
    changed: usize,
    untracked: usize,
}

impl Changes {
    /// The changes `status` lists, none when it lists none.
    fn of(status: &str) -> Option<Self> {
        let mut records = status.split('\0').filter(|record| !record.is_empty());
        let (mut changed, mut untracked) = (0, 0);
        while let Some(record) = records.next() {
            changed += 1;
            match record.as_bytes()[0] {
                b'?' => untracked += 1,
                // A rename or copy is followed by the path it came from.
                b'2' => drop(records.next()),
                _ => {}
            }
        }
        (changed > 0).then_some(Self { changed, untracked })
    }
}

impl std::fmt::Display for Changes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", plural(self.changed, "uncommitted change"))?;
        if self.untracked > 0 {
            write!(f, " ({} untracked)", self.untracked)?;
        }
        Ok(())
    }
}

mod orphan;

#[cfg(test)]
mod tests;
