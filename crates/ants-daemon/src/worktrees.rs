//! A git worktree per thread, so the threads of one ant running at once do not edit and build in the same checkout.
//!
//! Each thread works in `<home>/worktrees/<thread>`, a worktree of the repository the ant's workdir is in, on its own
//! branch `ants/<ant>/<thread>` started from the default branch of the repository's default remote, fetched first, or
//! with [`Base::Head`] from the repository's `HEAD` ([`Worktrees::with_base`]). A branch rather than a detached `HEAD`
//! keeps what the thread committed reachable after its worktree is removed, and two worktrees never need the same branch.
//! The worktree is created on the thread's first prompt, reused whenever its harness starts again (so session/load
//! sees the same directory) and removed by the daemon-wide [`sweep::Sweeper`] once nothing would be lost by it
//! (`Worktrees::verify`), along with its branch. Worktrees left behind once the option is turned off are swept the
//! same way ([`Worktrees::left_behind`]), no new one being created. A worktree holding work that would be lost is kept,
//! and reported by `ants doctor` ([`state`]).
//!
//! A worktree removed whose thread gets a message later is made again at the same path, so the thread's kept session
//! resumes there, on the branch it was on: from the remote while that still has the branch, else from the base, a local
//! branch holding commits the remote lacks being checked out as it is ([`Worktrees::checkout`], [`Recreated`]).
//!
//! A repository with no commit has nothing to start a branch from: its threads work in the workdir, shared, until it
//! has one. From then on each new thread gets its worktree, while the threads that started in the workdir stay there,
//! where their sessions are: the pool asks for no worktree for a thread whose stored session worked in the workdir
//! (`crate::pool`).
//!
//! Ants of one daemon may share a repository. Git does not take a `git worktree prune` beside a `git worktree add` on
//! one repository (the prune removes the add's half-made registration), so the removals, prunes and branch deletions
//! of a repository go alone across the daemon, by its git common directory. Adds do run beside each other,
//! `ADDS_AT_ONCE` at a time, so a burst of new threads, of one ant or many, does not wait for each checkout one after
//! the other. Within one ant, a removal, a prune and the making again of a removed worktree, which may take a branch
//! another thread wants, go alone (`changing`), so a thread's worktree is never removed while it is being set up. A
//! worktree on a new branch is registered by hand rather than by `git worktree add`, which takes the longer the more
//! worktrees the repository has (`register`). It is removed by hand too, with its branch: `git worktree
//! remove`, `git worktree prune` and `git branch --delete` take the longer as well, while new threads' worktrees wait
//! for the removal. An add that fails anyway, as with another process's git racing it, is tried once more, alone, and
//! a branch made by an add that failed is deleted; an add git does not finish within [`ADD_TIMEOUT`] is stopped, and
//! failed. Failed checkouts clear their partial directories and registrations; a host failure is distinguished from
//! an ordinary Git failure, so the daemon can keep messages waiting without spending attempts. Fetches of one repository
//! go one at a time, apart from those changes, so they do not clash on the remote's refs while other ants' worktrees
//! need not wait for the remote. Concurrent upstream requests for the same remote and Git environment share a fetch.
//! A branch created by the daemon for a thread and left without a worktree, as by a daemon killed while adding one, is
//! deleted once its thread has no session, unless it holds commits or a checkout still uses it
//! ([`Worktrees::prune_orphans`]).

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use self::changing::Changing;
use self::repository::{Repository, repository};
use crate::process::git;
use ants_proto::{TaskId, ThreadId, UserId};
use anyhow::{Context as _, Result, bail};
use chrono::Utc;
use serde::Deserialize;

mod branches;
mod changing;
pub mod disk;
mod policy;
pub(crate) mod processes;
mod recreate;
mod register;
mod repository;
pub mod retire;
pub mod state;
pub mod sweep;
mod verify;

pub use self::branches::Branch;
pub use self::policy::{per_thread, shares_git_workdir};
pub use self::recreate::{Checkout, Recreated};
pub(crate) use self::verify::PrChecks;
pub use self::verify::{Fetched, Outcome, Verdict, Verified};

/// Longest a git fetch for a thread's new branch may take.
pub const FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// Longest the making of one thread's worktree may take, its checkout and the repository's `post-checkout` hook
/// included.
pub const ADD_TIMEOUT: Duration = Duration::from_secs(120);

/// The default of the ant config key `worktree_cap`: bytes of disk the ant's worktrees may take, 100 GB.
pub const DEFAULT_WORKTREE_CAP: u64 = 100 << 30;

/// How many worktrees are made at once in one repository, across the daemon's ants.
const ADDS_AT_ONCE: u32 = 4;

/// Where a thread's new branch starts: the ant config key `worktree_base`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Base {
    /// The repository's `HEAD`.
    Head,
    /// The default branch of the repository's default remote, fetched first. `HEAD` when no remote exists, or with a
    /// warning when the fetch fails or the remote's default branch is unknown. The current branch's upstream is never
    /// a fallback for a new worktree.
    #[default]
    Upstream,
}

impl Base {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Upstream => "upstream",
        }
    }
}

/// A thread's worktree that could not be made, the context of the error: the thread's prompt does not run, rather than
/// run in the workdir live threads share, and its message waits in hand, spending no delivery, to be tried again.
/// Nothing ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorktreeFailed(pub(crate) Option<HostFailure>);

/// A checkout failure of the host, shared by its threads: no message can get past it until the condition clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HostFailure {
    Storage,
    Permission,
    ReadOnly,
    Resources,
    Io,
}

impl HostFailure {
    /// Git reports OS errors in stderr as text; Rust filesystem failures keep their `io::ErrorKind` as well.
    pub(crate) fn of(error: &anyhow::Error) -> Option<Self> {
        if error.chain().any(|cause| {
            cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::StorageFull)
        }) {
            return Some(Self::Storage);
        }
        if error.chain().any(|cause| {
            cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        }) {
            return Some(Self::Permission);
        }
        if error.chain().any(|cause| {
            cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::ReadOnlyFilesystem)
        }) {
            return Some(Self::ReadOnly);
        }
        if error.chain().any(|cause| {
            cause.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::OutOfMemory)
        }) {
            return Some(Self::Resources);
        }
        let text = format!("{error:#}").to_ascii_lowercase();
        if [
            "no space left on device",
            "not enough space on the disk",
            "disk full",
            "disk quota exceeded",
            "enospc",
            "edquot",
        ]
        .iter()
        .any(|part| text.contains(part))
        {
            Some(Self::Storage)
        } else if ["permission denied", "operation not permitted", "access is denied"]
            .iter()
            .any(|part| text.contains(part))
            || ["eacces", "eperm"].iter().any(|code| has_code(&text, code))
        {
            Some(Self::Permission)
        } else if ["read-only file system", "read-only filesystem", "the media is write protected"]
            .iter()
            .any(|part| text.contains(part))
            || has_code(&text, "erofs")
        {
            Some(Self::ReadOnly)
        } else if ["too many open files", "too many files open", "cannot allocate memory", "out of memory"]
            .iter()
            .any(|part| text.contains(part))
            || ["emfile", "enfile", "enomem"].iter().any(|code| has_code(&text, code))
        {
            Some(Self::Resources)
        } else if ["input/output error", "i/o error"].iter().any(|part| text.contains(part)) || has_code(&text, "eio") {
            Some(Self::Io)
        } else {
            None
        }
    }

    pub(crate) fn key(self) -> &'static str {
        match self {
            Self::Storage => "storage",
            Self::Permission => "permission",
            Self::ReadOnly => "read-only",
            Self::Resources => "resources",
            Self::Io => "io",
        }
    }
}

fn has_code(text: &str, code: &str) -> bool {
    text.split(|c: char| !c.is_ascii_alphanumeric()).any(|word| word == code)
}

impl std::fmt::Display for WorktreeFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("creating the thread's git worktree")
    }
}

impl std::error::Error for WorktreeFailed {}

/// The checkout marker could not be inspected before an add: existing files and registration must not be cleared.
#[derive(Debug)]
struct CheckoutInspection;

impl std::fmt::Display for CheckoutInspection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("could not inspect the checkout before adding it")
    }
}

impl std::error::Error for CheckoutInspection {}

/// The directory and marker left by this add, so a checkout made by another add is never cleared on retry.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckoutIdentity {
    directory: FileIdentity,
    marker: Option<(FileIdentity, Vec<u8>)>,
}

impl CheckoutIdentity {
    fn of(path: &Path) -> Result<Option<Self>> {
        let meta = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("inspecting {}", path.display())),
        };
        if !meta.is_dir() && !(meta.is_symlink() && std::fs::metadata(path)?.is_dir()) {
            bail!("{} is not a directory for a git worktree marker", path.display());
        }
        let marker = if checkout_marker(path)? {
            let git = path.join(".git");
            let identity = FileIdentity::of(&std::fs::symlink_metadata(&git)?)?;
            let contents = std::fs::read(&git).with_context(|| format!("reading {}", git.display()))?;
            Some((identity, contents))
        } else {
            None
        };
        Ok(Some(Self { directory: FileIdentity::of(&meta)?, marker }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(not(unix))]
    created: std::time::SystemTime,
}

impl FileIdentity {
    fn of(meta: &std::fs::Metadata) -> Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Ok(Self { device: meta.dev(), inode: meta.ino() })
        }
        #[cfg(not(unix))]
        {
            Ok(Self { created: meta.created().context("reading the creation time of a checkout")? })
        }
    }
}

#[derive(Debug)]
struct PartialCheckout(CheckoutIdentity, String);

impl std::fmt::Display for PartialCheckout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.1)
    }
}

impl std::error::Error for PartialCheckout {}

pub struct Worktrees {
    pub(crate) git_env: crate::process::GitEnv,
    ant: UserId,
    /// Where git is run for the repository: the top level of its main worktree, or its git directory for worktrees left
    /// behind.
    repo: PathBuf,
    /// Where the workdir is inside the repository, so a thread works at the same place in its own worktree.
    within: PathBuf,
    /// The ant's workdir, where threads work while the repository has no commit.
    workdir: PathBuf,
    /// Whether the repository was seen with a commit: looked for at each new thread until there is one.
    born: AtomicBool,
    /// A directory per thread.
    dir: PathBuf,
    /// What orders the changes to the ant's worktrees: checkouts of different threads at once, any other change alone,
    /// so a thread's worktree is never removed while it is being set up.
    changing: Changing,
    /// What orders the changes to the repository's worktrees and branches, and its fetches, shared by every ant of the
    /// daemon working in it ([`repository::repository`]). Its [`repository::Changes`] are taken after
    /// [`Worktrees::changing`], never before.
    repository: Arc<Repository>,
    /// The repository's git common directory, where its worktrees are registered.
    common: PathBuf,
    /// Whether a thread's worktree on a new branch is registered by hand rather than by `git worktree add`
    /// ([`register`]).
    by_hand: bool,
    /// Where a thread's new branch starts.
    base: Base,
    /// Longest the making of one worktree may take.
    add_timeout: Duration,
    /// What is kept of the worktrees in `<home>/worktrees.json` ([`state`]).
    state: Arc<state::Store>,
}

impl Worktrees {
    /// The worktrees of the ant's threads under `home`, of the repository `workdir` is in. None, with a warning, when
    /// it is in none or git cannot be run: the threads then share the workdir. So do, with a warning, those starting
    /// while the repository has no commit to start a branch from ([`Worktrees::checkout`]).
    pub async fn find(ant: &UserId, workdir: &Path, home: &Path) -> Option<Self> {
        match git(workdir, ["rev-parse", "--show-toplevel", "--show-prefix"]).await {
            Ok(out) => {
                let mut lines = out.lines();
                let repo = PathBuf::from(lines.next().unwrap_or_default());
                let within = Path::new(lines.next().unwrap_or_default()).components().collect();
                let born = has_commit(workdir).await;
                if born {
                    tracing::info!(repo = %repo.display(), "giving each thread its own git worktree");
                } else {
                    tracing::warn!(
                        workdir = %workdir.display(),
                        "the workdir's git repository has no commits yet; threads share the workdir until it has one"
                    );
                }
                let dir = home.join("worktrees");
                let (git_dir, common) = match git(workdir, ["rev-parse", "--git-dir", "--git-common-dir"]).await {
                    Ok(dirs) => {
                        let mut dirs = dirs.lines().map(|dir| workdir.join(dir.trim()));
                        let git_dir = dirs.next().unwrap_or_else(|| repo.join(".git"));
                        (git_dir.clone(), dirs.next().unwrap_or(git_dir))
                    }
                    Err(e) => {
                        tracing::warn!(error = format!("{e:#}"), "finding the repository's git directory");
                        (repo.join(".git"), repo.join(".git"))
                    }
                };
                let by_hand = register::by_hand(workdir, &git_dir).await;
                let worktrees = Self::new(ant, repo, within, dir, &common);
                Some(Self { workdir: workdir.to_owned(), born: AtomicBool::new(born), by_hand, ..worktrees })
            }
            Err(e) => {
                tracing::warn!(
                    workdir = %workdir.display(),
                    error = format!("{e:#}"),
                    "workdir is not in a git repository; its threads share it"
                );
                None
            }
        }
    }

    /// The worktrees left under `home` by the ant's threads, to be removed as their sessions expire while no new one is
    /// created. None when there are none, or, with a warning, when none of them is in a repository. The repository is
    /// found from the worktrees, not the workdir, which may have changed since.
    pub async fn left_behind(ant: &UserId, home: &Path) -> Option<Self> {
        let dir = home.join("worktrees");
        let threads = threads_in(&dir);
        if threads.is_empty() {
            return None;
        }
        for thread in &threads {
            let path = dir.join(thread.as_str());
            // Checked first, as git would otherwise look for a repository around the home.
            if !path.join(".git").is_file() {
                continue;
            }
            if let Ok(common) = git(&path, ["rev-parse", "--git-common-dir"]).await {
                let repo = path.join(common.trim());
                tracing::info!(
                    worktrees = %dir.display(),
                    "removing the git worktrees left by threads once their sessions expire"
                );
                let common = repo.clone();
                return Some(Self::new(ant, repo, PathBuf::new(), dir, &common));
            }
        }
        tracing::warn!(worktrees = %dir.display(), "keeping the thread worktrees left in no git repository");
        None
    }

    fn new(ant: &UserId, repo: PathBuf, within: PathBuf, dir: PathBuf, common: &Path) -> Self {
        let common = common.canonicalize().unwrap_or_else(|_| common.to_owned());
        Self {
            git_env: Default::default(),
            ant: ant.clone(),
            repo,
            within,
            workdir: PathBuf::new(),
            born: AtomicBool::new(true),
            changing: Changing::default(),
            repository: repository(&common),
            common,
            by_hand: false,
            base: Base::default(),
            add_timeout: ADD_TIMEOUT,
            state: Arc::new(state::Store::open(dir.parent().unwrap_or(Path::new("")))),
            dir,
        }
    }

    pub(crate) fn with_git_env(self, git_env: crate::process::GitEnv) -> Self {
        Self { git_env, ..self }
    }

    /// What is kept of the worktrees on disk ([`state`]).
    pub fn state(&self) -> &Arc<state::Store> {
        &self.state
    }

    /// Whether `cwd` is in one of the ant's worktrees.
    pub(crate) fn holds(&self, cwd: &Path) -> bool {
        cwd.starts_with(&self.dir)
    }

    /// Note that a prompt of `thread` started or ended now, saving the file when that is due ([`state::Store::touch`]).
    pub(crate) async fn touched(&self, thread: &ThreadId) {
        if self.state.touch(thread, Utc::now()) {
            self.state.save_or_warn().await;
        }
    }

    /// Delete `target`, a build output in `thread`'s worktree, once `release` releases its idle harness and the checks
    /// under the worktree lock still pass. A prompt starting meanwhile waits for its checkout until deletion ends.
    pub(crate) async fn delete_build_output(
        &self,
        thread: &ThreadId,
        target: PathBuf,
        idle: Duration,
        release: impl AsyncFnOnce(&ThreadId) -> bool,
    ) -> std::io::Result<bool> {
        let _changing = self.changing.alone().await;
        if !release(thread).await || sweep::build_output(&self.path(thread)).await.is_none() {
            return Ok(false);
        }
        tokio::task::spawn_blocking(move || disk::delete_build_output(&target, idle))
            .await
            .map_err(std::io::Error::other)?
    }

    /// Note that `thread` works on `task`, saved at once.
    pub async fn works_on(&self, thread: &ThreadId, task: &TaskId) {
        if self.state.record_task(thread, task) {
            self.state.save_or_warn().await;
        }
    }

    /// The same, starting a thread's new branch from `base`, which also tells what the commits of a branch are compared
    /// with ([`Worktrees::ahead`]).
    #[must_use]
    pub fn with_base(self, base: Base) -> Self {
        Self { base, ..self }
    }

    /// The directory the thread works in, in its worktree, which is created when missing, and how it was made again
    /// when the thread's earlier worktree was removed ([`Recreated`]). The workdir instead, shared, while the
    /// repository has no commit: whoever asks keeps a thread that started there in it.
    pub async fn checkout(&self, thread: &ThreadId) -> Result<Checkout> {
        let _changing = self.changing_for(thread).await?;
        self.checkout_locked(thread).await
    }

    /// What a checkout of `thread` holds: the thread, beside other threads' checkouts, or the ant's worktrees alone to
    /// make again a removed worktree, whose branch another thread may want.
    async fn changing_for(&self, thread: &ThreadId) -> Result<Hold<'_>> {
        loop {
            if self.recreates(thread)? {
                return Ok(Hold::Alone { _guard: self.changing.alone().await });
            }
            let held = self.changing.thread(thread).await;
            // Removed while waiting: made again alone.
            if !self.recreates(thread)? {
                return Ok(Hold::Thread { _guard: held });
            }
        }
    }

    /// Whether the thread's worktree is to be made again, as it was removed.
    fn recreates(&self, thread: &ThreadId) -> Result<bool> {
        Ok(self.state.removed(thread).is_some() && !checkout_marker(&self.path(thread))?)
    }

    /// Keep the worktree locks until Git and its cleanup finish, even if the prompt is cancelled.
    pub(crate) async fn checkout_for_prompt(self: Arc<Self>, thread: ThreadId) -> Result<Checkout> {
        let (mut answer, result) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let held = tokio::select! {
                biased;
                () = answer.closed() => return,
                held = self.changing_for(&thread) => held,
            };
            let checkout = match held {
                Ok(_changing) => self.checkout_locked(&thread).await,
                Err(e) => Err(e),
            };
            let _ = answer.send(checkout);
        });
        result.await?
    }

    async fn checkout_locked(&self, thread: &ThreadId) -> Result<Checkout> {
        let path = self.path(thread);
        let mut recreated = None;
        if !checkout_marker(&path)? {
            if self.unborn().await {
                tracing::info!(%thread, workdir = %self.workdir.display(), "the thread works in the shared workdir");
                return Ok(Checkout { cwd: self.workdir.clone(), recreated: None });
            }
            let began = Instant::now();
            match self.state.removed(thread) {
                Some(removed) => recreated = Some(self.recreate(thread, &path, &removed).await?),
                None => self.add(thread, &path).await?,
            }
            self.state.note_new(thread);
            tracing::info!(
                %thread,
                worktree = %path.display(),
                took_ms = began.elapsed().as_millis(),
                recreated = recreated.is_some(),
                "created the thread's git worktree"
            );
        }
        if self.state.removed(thread).is_some() {
            self.state.forget_removed(thread);
            self.state.save_or_warn().await;
        }
        let cwd = if self.within.as_os_str().is_empty() { path } else { path.join(&self.within) };
        if !cwd.is_dir() {
            bail!("{} is not in the thread's worktree", self.within.display());
        }
        Ok(Checkout { cwd, recreated })
    }

    /// Whether the repository still has no commit, looked for until there is one.
    async fn unborn(&self) -> bool {
        if self.born.load(Ordering::Relaxed) {
            return false;
        }
        if !has_commit(&self.repo).await {
            return true;
        }
        self.born.store(true, Ordering::Relaxed);
        tracing::info!(
            repo = %self.repo.display(),
            "the repository has a commit now: giving each new thread its own git worktree"
        );
        false
    }

    /// Delete the branch of each thread of the ant that has no worktree and holds no commits, once `expired` tells the
    /// thread has no session: one left by an add cut short, as when the daemon was killed. `expired` is asked with no
    /// lock held, as it may take long; the branch is checked again under the worktree lock before it goes.
    pub async fn prune_orphans(&self, mut expired: impl AsyncFnMut(&ThreadId) -> bool) {
        for thread in self.branched().await {
            // Counted first, so a branch kept for its commits is never taken for an expired thread again.
            if !self.count(&thread).await.is_ok_and(|b| b.commits == 0) {
                continue;
            }
            if !expired(&thread).await {
                continue;
            }
            let _changing = self.changing.alone().await;
            let branch = self.branch(&thread);
            match branches::empty_checkout(&self.path(&thread)) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::warn!(%thread, %branch, error = format!("{e:#}"), "keeping the branch: could not check its checkout");
                    continue;
                }
            }
            let tip = match git(&self.repo, ["rev-parse", "--verify", "--quiet", &format!("refs/heads/{branch}")]).await
            {
                Ok(tip) => tip.trim().to_owned(),
                Err(e) => {
                    tracing::warn!(%thread, %branch, error = format!("{e:#}"), "reading the orphan's branch tip");
                    continue;
                }
            };
            if !self.count(&thread).await.is_ok_and(|b| b.commits == 0) {
                continue;
            }
            let _alone = self.repository.changes.alone().await;
            match self.owns_branch(&branch).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::warn!(%thread, %branch, error = format!("{e:#}"), "keeping a branch whose ownership cannot be read");
                    continue;
                }
            }
            if let Err(e) = self.branch_unclaimed(&self.path(&thread), &branch).await {
                tracing::warn!(%thread, %branch, error = format!("{e:#}"), "keeping the thread's branch with an uncertain checkout claim");
                continue;
            }
            if let Err(e) = self.remove_empty_checkout(&thread) {
                tracing::warn!(%thread, %branch, error = format!("{e:#}"), "keeping the branch: could not remove its empty checkout");
                continue;
            }
            match self.delete_branch_at(&branch, Some(&tip)).await {
                Ok(()) => tracing::info!(%thread, %branch, "deleted the thread's branch left without a worktree"),
                Err(e) => tracing::warn!(%thread, %branch, error = format!("{e:#}"), "deleting the thread's branch"),
            }
        }
    }

    fn remove_empty_checkout(&self, thread: &ThreadId) -> Result<()> {
        let path = self.path(thread);
        match std::fs::remove_dir(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e).with_context(|| format!("removing empty checkout {}", path.display())),
        }
    }

    /// The repository the worktrees belong to.
    pub fn repo(&self) -> &Path {
        &self.repo
    }

    /// The ant the worktrees are of.
    pub fn ant(&self) -> &UserId {
        &self.ant
    }

    /// The directory holding a directory per thread.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The repository's git common directory, which tells ants working in one repository apart from those that do not.
    pub fn common(&self) -> &Path {
        &self.common
    }

    /// The threads with a worktree.
    pub fn threads(&self) -> Vec<ThreadId> {
        threads_in(&self.dir)
    }

    fn path(&self, thread: &ThreadId) -> PathBuf {
        self.dir.join(thread.as_str())
    }

    fn branch(&self, thread: &ThreadId) -> String {
        ants_proto::worker_branch(&self.ant, thread)
    }

    /// Create the thread's worktree at `path`, on its branch, made when missing. Tried again once failed, alone, after
    /// forgetting the worktrees whose directory is gone; an unclaimed branch the add made is deleted when that fails too.
    async fn add(&self, thread: &ThreadId, path: &Path) -> Result<()> {
        let branch = self.branch(thread);
        let existed = self.has_branch(&branch).await;
        // Fetched before the repository is taken, so other ants' worktrees need not wait for the remote.
        let start = if existed { None } else { Some(self.start(thread).await) };
        self.add_on(thread, path, &branch, start.as_deref()).await
    }

    /// [`Worktrees::add`] on `branch`: made at `new` when given, else checked out as it is.
    async fn add_on(&self, thread: &ThreadId, path: &Path, branch: &str, new: Option<&str>) -> Result<()> {
        let start = new.unwrap_or("HEAD");
        let mut observed = None;
        let first = {
            let _adding = self.repository.changes.adding().await;
            self.try_add(path, branch, new, &mut observed).await
        };
        let Err(first) = first else { return Ok(()) };
        if first.is::<CheckoutInspection>() {
            return Err(first);
        }
        tracing::info!(%thread, error = format!("{first:#}"), "creating the thread's git worktree again");
        // Alone, as the prune would take the half-made worktrees of other adds for gone.
        let _alone = self.repository.changes.alone().await;
        let partial = first.downcast_ref::<PartialCheckout>().map(|partial| &partial.0);
        let Err(mut e) = self.retry_add(path, branch, start, partial, &mut observed).await else { return Ok(()) };
        if e.is::<CheckoutInspection>() {
            return Err(e);
        }
        if let Some(partial) = e.downcast_ref::<PartialCheckout>() {
            let current = CheckoutIdentity::of(path).map_err(|e| e.context(CheckoutInspection))?;
            if current.as_ref().is_some_and(|current| current != &partial.0) {
                return Err(e);
            }
            if let Err(cleanup) = clear_failed(path) {
                tracing::warn!(%thread, error = format!("{cleanup:#}"), "removing the failed worktree checkout");
                e = e.context(format!("also failed to remove the checkout: {cleanup:#}"));
            }
            self.forget_failed(path);
        }
        let mut locked = false;
        if e.is::<PartialCheckout>() && new.is_some() && branch == self.branch(thread) {
            let lock = self.common.join(format!("refs/heads/{branch}.lock"));
            match std::fs::symlink_metadata(&lock) {
                Ok(_) => {
                    locked = true;
                    tracing::warn!(%thread, %branch, lock = %lock.display(), "leaving a git ref lock after checkout failed; its owner must release it");
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    locked = true;
                    tracing::warn!(%thread, %branch, lock = %lock.display(), error = %e, "reading the git ref lock after checkout failed");
                }
            }
        }
        if e.is::<PartialCheckout>()
            && new.is_some()
            && branch == self.branch(thread)
            && !locked
            && self.has_branch(branch).await
        {
            match self.owns_branch(branch).await {
                Ok(true) => {
                    if let Some(tip) = observed.as_deref() {
                        if let Err(e) = self.delete_failed_branch(path, branch, tip).await {
                            tracing::warn!(%thread, %branch, error = format!("{e:#}"), "keeping the branch of a failed worktree");
                        }
                    } else {
                        tracing::warn!(%thread, %branch, "keeping the branch of a failed worktree: its tip was not observed");
                    }
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(%thread, %branch, error = format!("{e:#}"), "checking ownership of the branch of a failed worktree");
                }
            }
        }
        // The first failure can name the host condition even when the retry failed while cleaning it up.
        if HostFailure::of(&first).is_some() && HostFailure::of(&e).is_none() {
            e = e.context(format!("first checkout failed: {first:#}"));
        }
        Err(e)
    }

    /// An owned branch left by a failed add is removable only if still unclaimed and at its observed tip.
    async fn delete_failed_branch(&self, path: &Path, branch: &str, tip: &str) -> Result<()> {
        self.branch_unclaimed(path, branch).await?;
        self.delete_branch_at(branch, Some(tip)).await
    }

    /// Retry after an add failed: inspect before clearing anything, since another checkout can have appeared meanwhile.
    async fn retry_add(
        &self,
        path: &Path,
        branch: &str,
        start: &str,
        partial: Option<&CheckoutIdentity>,
        observed: &mut Option<String>,
    ) -> Result<()> {
        let current = CheckoutIdentity::of(path).map_err(|e| e.context(CheckoutInspection))?;
        if let Some(current) = &current
            && partial != Some(current)
        {
            if current.marker.is_some() {
                return Ok(());
            }
            if partial.is_none_or(|p| current.directory != p.directory || p.marker.is_some()) {
                bail!("{} appeared while retrying the checkout and has no git worktree marker", path.display());
            }
        }
        // Forget worktrees whose directory is gone, as what the failed add left, which git would not add again.
        clear_failed(path)?;
        if partial.is_some() {
            self.forget_failed(path);
        }
        // A failed by-hand checkout may already have created the branch: retry as an existing branch with Git.
        let tip = self.branch_ref_tip(branch).await?;
        if observed.is_none() {
            *observed = tip.clone();
        }
        self.try_add(path, branch, tip.is_none().then_some(start), observed).await
    }

    fn forget_failed(&self, path: &Path) {
        if let Some(name) = path.file_name() {
            let dir = self.dir.canonicalize().unwrap_or_else(|_| self.dir.clone());
            self.forget_cut_short(&dir.join(name));
        }
    }

    /// One attempt at [`Worktrees::add`]: on `branch` with `git worktree add`, or a new branch started from `new` when
    /// given, registered by hand where it can be ([`register`]). Fails when git does not finish within
    /// [`Worktrees::add_timeout`]. Registrations of `path` left by an attempt cut short are forgotten first.
    async fn try_add(&self, path: &Path, branch: &str, new: Option<&str>, observed: &mut Option<String>) -> Result<()> {
        // Left over from an add that failed half-way: it is no worktree, and in the way of a new one.
        if checkout_marker(path).map_err(|e| e.context(CheckoutInspection))? {
            return Ok(());
        }
        clear_failed(path)?;
        std::fs::create_dir_all(&self.dir).with_context(|| format!("creating {}", self.dir.display()))?;
        // Git accepts an empty directory; making it first records which checkout this add owns.
        match std::fs::create_dir(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                checkout_marker(path).map_err(|e| e.context(CheckoutInspection))?;
                return Err(e).with_context(|| format!("another checkout appeared at {}", path.display()));
            }
            Err(e) => return Err(e).with_context(|| format!("creating {}", path.display())),
        }
        let directory = FileIdentity::of(&std::fs::symlink_metadata(path)?)?;
        if let (Some(name), Ok(dir)) = (path.file_name(), self.dir.canonicalize()) {
            self.forget_cut_short(&dir.join(name));
        }
        let result = async {
            let owned = if let Some(start) = new
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.parse::<ThreadId>().ok())
                    .is_some_and(|thread| self.branch(&thread) == branch)
            {
                self.create_owned_branch(branch, start, observed).await?;
                true
            } else {
                false
            };
            let args: Vec<&OsStr> = match new {
                Some(start) if self.by_hand => return self.register(path, branch, start, owned).await,
                None => vec!["worktree".as_ref(), "add".as_ref(), "--quiet".as_ref(), path.as_ref(), branch.as_ref()],
                Some(_) if owned => {
                    // The branch was just created exclusively; skip Git's checked-out-elsewhere refusal.
                    vec![
                        "worktree".as_ref(),
                        "add".as_ref(),
                        "--quiet".as_ref(),
                        "--force".as_ref(),
                        path.as_ref(),
                        branch.as_ref(),
                    ]
                }
                Some(start) => {
                    let path = path.as_os_str();
                    // No upstream for a custom branch made from a remote branch.
                    let args = ["worktree", "add", "--quiet", "--force", "--no-track", "-b", branch].map(OsStr::new);
                    args.into_iter().chain([path, OsStr::new(start)]).collect()
                }
            };
            self.git_env.git(&self.repo, args, self.add_timeout).await.map(drop)
        };
        let Err(e) = result.await else { return Ok(()) };
        let current = CheckoutIdentity::of(path).map_err(|e| e.context(CheckoutInspection))?;
        if let Some(current) = &current
            && current.directory == directory
        {
            let message = e.to_string();
            return Err(e.context(PartialCheckout(current.clone(), message)));
        }
        if current.is_none() {
            let message = e.to_string();
            return Err(e.context(PartialCheckout(CheckoutIdentity { directory, marker: None }, message)));
        }
        Err(e)
    }
}

/// Whether `path` has a worktree's `.git` file. Only a missing marker permits an add; an inspection error or an
/// unexpected marker must never make checkout clear files that could belong to a live worktree.
fn checkout_marker(path: &Path) -> Result<bool> {
    let marker = path.join(".git");
    let inspect = || format!("inspecting {}", marker.display());
    match std::fs::symlink_metadata(&marker) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => match std::fs::symlink_metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e).with_context(inspect),
            Ok(meta) if meta.is_dir() => Ok(false),
            Ok(_) => bail!("{} is not a directory for a git worktree marker", path.display()),
        },
        Err(e) => Err(e).with_context(inspect),
        Ok(meta) => {
            if meta.is_symlink() {
                let target = std::fs::metadata(&marker).with_context(inspect)?;
                if target.is_file() {
                    return Ok(true);
                }
            } else if meta.is_file() {
                return Ok(true);
            }
            bail!("{} is not a regular git worktree marker", marker.display())
        }
    }
}

/// Remove a failed checkout, including any files it left behind. A missing directory is already clean.
fn clear_failed(path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("removing {}", path.display())),
    }
}

impl Worktrees {
    /// Remove the worktree `path` of `thread` and its registration, by hand where it can be ([`Worktrees::unregister`]),
    /// else with git. Held alone ([`repository::Changes::alone`]) by the caller.
    async fn unlink(&self, thread: &ThreadId, path: &Path) -> Result<()> {
        if let Err(e) = self.unregister(path) {
            tracing::debug!(%thread, error = format!("{e:#}"), "removing the thread's git worktree with git");
            let removed =
                git(&self.repo, [OsStr::new("worktree"), "remove".as_ref(), "--force".as_ref(), path.as_ref()]).await;
            if let Err(e) = removed {
                if path.join(".git").exists() {
                    return Err(e);
                }
                std::fs::remove_dir_all(path).with_context(|| format!("removing {}", path.display()))?;
            }
            git(&self.repo, ["worktree", "prune"]).await?;
        }
        Ok(())
    }
}

/// What a checkout holds ([`Worktrees::changing_for`]).
enum Hold<'a> {
    Thread { _guard: changing::Thread<'a> },
    Alone { _guard: tokio::sync::RwLockWriteGuard<'a, ()> },
}

/// Whether the repository `dir` is in has a commit at its `HEAD`.
async fn has_commit(dir: &Path) -> bool {
    git(dir, ["rev-parse", "--verify", "--quiet", "HEAD^{commit}"]).await.is_ok()
}

/// The threads with a directory in `dir`.
fn threads_in(dir: &Path) -> Vec<ThreadId> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut threads: Vec<ThreadId> =
        entries.flatten().filter_map(|entry| entry.file_name().to_str()?.parse().ok()).collect();
    threads.sort();
    threads
}

#[cfg(test)]
mod tests;
