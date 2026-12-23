//! Proof that every file left after Git lost a registration is already in the thread's commit.
//! The missing HEAD could have tracked even a file ignored on that branch. Never apply ignore rules,
//! clean filters or a replacement index to infer what the missing checkout tracked.

use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};

use super::{STATUS_TIMEOUT, Worktrees, run};
use crate::process::LOCAL_GIT;
use crate::worktrees::register::normalize;

const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
type Heads = std::collections::BTreeMap<PathBuf, String>;

impl Worktrees {
    pub(super) async fn check_orphan(&self, path: &Path, branch: &str, sha: &str) -> Result<()> {
        let common = self.common.clone();
        let checkout = path.canonicalize()?;
        let args = ["--no-replace-objects", "ls-tree", "--full-tree", "-rz", sha];
        let tree = run("git", &self.repo, args, &[], Some(STATUS_TIMEOUT)).await?;
        let entries: Vec<_> = tree.split_terminator('\0').collect();
        let count = entries.len();
        let root = checkout.clone();
        let mut files = tokio::task::spawn_blocking(move || inventory(&checkout, count)).await??;
        ensure!(count == files.len(), "extra or missing files");
        let mut expected = Vec::with_capacity(count);
        for entry in entries {
            let Some((header, name)) = entry.split_once('\t') else { anyhow::bail!("invalid tree entry") };
            let Some((mode, hash)) = header.split_once(" blob ") else { anyhow::bail!("unsupported tree entry") };
            let Some(executable) = files.remove(Path::new(name)) else { anyhow::bail!("missing {name}") };
            ensure!(mode == if executable { "100755" } else { "100644" }, "different mode for {name}");
            expected.push((root.join(name), hash));
        }
        for batch in expected.chunks(64) {
            let args = ["hash-object", "--no-filters", "--"].map(std::ffi::OsString::from);
            let args = args.into_iter().chain(batch.iter().map(|(file, _)| file.as_os_str().to_owned()));
            let hashes = run("git", &self.repo, args, &[], Some(STATUS_TIMEOUT)).await?;
            ensure!(hashes.lines().eq(batch.iter().map(|(_, hash)| *hash)), "uncommitted changes");
        }
        let reference = format!("refs/heads/{branch}");
        let heads = self.registration_heads().await?;
        tokio::task::spawn_blocking(move || unclaimed(&common, &root, &reference, &heads)).await?
    }

    /// Orphan branch cleanup checks HEADs, not unrelated `gitdir` backlinks that Git itself can wait on.
    pub(in crate::worktrees) async fn branch_unclaimed(
        &self,
        thread: &ants_proto::ThreadId,
        branch: &str,
    ) -> Result<()> {
        let common = self.common.clone();
        let reference = format!("refs/heads/{branch}");
        let path = self.path(thread);
        let heads = self.registration_heads().await?;
        tokio::task::spawn_blocking(move || branch_unclaimed(&common, &path, &reference, &heads)).await?
    }

    /// Reftable writes a placeholder HEAD file; Git resolves each checkout's real HEAD from its own admin directory.
    async fn registration_heads(&self) -> Result<Heads> {
        let common = self.common.clone();
        let mut heads = tokio::task::spawn_blocking(move || registration_heads(&common)).await??;
        for (admin, head) in &mut heads {
            if head.trim() != "ref: refs/heads/.invalid" {
                continue;
            }
            let mut git_dir = std::ffi::OsString::from("--git-dir=");
            git_dir.push(admin);
            let symbolic = [git_dir.clone(), "symbolic-ref".into(), "--quiet".into(), "HEAD".into()];
            match git_head(&self.repo, symbolic).await? {
                Some(target) => {
                    let target = target.trim();
                    ensure!(target.starts_with("refs/heads/"), "invalid resolved HEAD at {}", admin.display());
                    *head = format!("ref: {target}");
                }
                None => {
                    let args = [git_dir, "rev-parse".into(), "--verify".into(), "HEAD".into()];
                    *head = run("git", &self.repo, args, &LOCAL_GIT, Some(HEAD_TIMEOUT))
                        .await
                        .with_context(|| format!("resolving detached HEAD at {}", admin.display()))?;
                }
            }
        }
        Ok(heads)
    }
}

/// Only exit 1 means detached; errors, including an unreadable offline HEAD or timeout, are uncertainty.
async fn git_head(repo: &Path, args: [std::ffi::OsString; 4]) -> Result<Option<String>> {
    use std::process::Stdio;

    let mut command = tokio::process::Command::new("git");
    crate::process::daemon_environment(&mut command, LOCAL_GIT);
    command.args(["-c", "credential.interactive=false"]).args(args).current_dir(repo);
    command.stdin(Stdio::null()).kill_on_drop(true);
    let out = tokio::time::timeout(HEAD_TIMEOUT, crate::process::output(command))
        .await
        .with_context(|| format!("resolving HEAD in {} timed out", repo.display()))??;
    match out.status.code() {
        Some(0) => Ok(Some(String::from_utf8(out.stdout).context("symbolic HEAD is not UTF-8")?)),
        Some(1) => Ok(None),
        _ => anyhow::bail!(
            "resolving HEAD in {}: {}: {}",
            repo.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ),
    }
}

fn registration_heads(common: &Path) -> Result<Heads> {
    let mut heads = Heads::new();
    heads.insert(common.to_owned(), registration_file(&common.join("HEAD"))?);
    let entries = match fs::read_dir(common.join("worktrees")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(heads),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let admin = entry?.path();
        heads.insert(admin.clone(), registration_file(&admin.join("HEAD"))?);
    }
    Ok(heads)
}

fn registration_file(path: &Path) -> Result<String> {
    const LIMIT: u64 = 16 * 1024;
    ensure!(path.symlink_metadata()?.is_file(), "not a regular registration file: {}", path.display());
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW;
        fs::File::from(open(path, flags, Mode::empty())?)
    };
    #[cfg(not(unix))]
    let file = fs::File::open(path)?;
    let mut text = String::new();
    file.take(LIMIT + 1).read_to_string(&mut text)?;
    ensure!(text.len() as u64 <= LIMIT && !text.trim().is_empty(), "invalid registration file: {}", path.display());
    Ok(text)
}

fn present(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(meta) => {
            ensure!(!meta.is_symlink(), "unexpected symlink at {}", path.display());
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Rebase and bisect can detach HEAD while retaining a claim on the original branch.
fn check_head(admin: &Path, reference: &str, heads: &Heads) -> Result<()> {
    if let Some(reason) = head_claim(admin, reference, heads)? {
        anyhow::bail!("{reason} {reference}");
    }
    Ok(())
}

fn head_claim(admin: &Path, reference: &str, heads: &Heads) -> Result<Option<&'static str>> {
    let head = heads.get(admin).with_context(|| format!("missing HEAD at {}", admin.display()))?;
    if let Some(target) = head.strip_prefix("ref:") {
        ensure!(
            target.trim().starts_with("refs/heads/") && target.split_whitespace().count() == 1,
            "invalid symbolic HEAD"
        );
        if target.trim() == reference {
            return Ok(Some("another checkout uses"));
        }
    } else {
        let sha = head.trim();
        ensure!(matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit()), "invalid HEAD");
    }
    for backend in ["rebase-merge", "rebase-apply"] {
        let dir = admin.join(backend);
        if !present(&dir)? {
            continue;
        }
        let name = registration_file(&dir.join("head-name"))?;
        let name = name.trim();
        ensure!(
            (name.starts_with("refs/heads/") && name.split_whitespace().count() == 1) || name == "detached HEAD",
            "unknown rebase branch"
        );
        if name == reference {
            return Ok(Some("rebase uses"));
        }
        let updates = dir.join("update-refs");
        if present(&updates)? {
            let refs = registration_file(&updates)?;
            if refs.lines().any(|line| line.trim() == reference) {
                return Ok(Some("rebase updates"));
            }
        }
    }
    let start = admin.join("BISECT_START");
    if present(&start)? || present(&admin.join("BISECT_LOG"))? {
        let name = registration_file(&start)?;
        ensure!(name.split_whitespace().count() == 1, "invalid bisect start");
        let short = reference.strip_prefix("refs/heads/").unwrap_or(reference);
        if name.trim() == short || name.trim() == reference {
            return Ok(Some("bisect uses"));
        }
    }
    Ok(None)
}

fn branch_unclaimed(common: &Path, own: &Path, reference: &str, heads: &Heads) -> Result<()> {
    check_head(common, reference, heads)?;
    let own = own
        .parent()
        .and_then(|parent| parent.canonicalize().ok())
        .zip(own.file_name())
        .map_or_else(|| own.join(".git"), |(parent, name)| parent.join(name).join(".git"));
    for admin in heads.keys().filter(|admin| admin.as_path() != common) {
        let Some(reason) = head_claim(admin, reference, heads)? else { continue };
        let link = registration_file(&admin.join("gitdir"))?;
        let target = admin.join(link.trim());
        ensure!(target.file_name().is_some_and(|name| name == ".git"), "invalid gitdir backlink");
        let checkout = target.parent().context("a worktree backlink has no checkout")?;
        match fs::metadata(checkout) {
            Ok(meta) => {
                ensure!(meta.is_dir(), "not a checkout directory: {}", checkout.display());
                anyhow::bail!("{reason} {reference}");
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && normalize(&target) == own => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => anyhow::bail!("{reason} {reference} (offline)"),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// A surviving registration may claim either the directory or the now available thread branch.
fn unclaimed(common: &Path, path: &Path, reference: &str, heads: &Heads) -> Result<()> {
    check_head(common, reference, heads)?;
    let git = path.join(".git").canonicalize()?;
    for admin in heads.keys().filter(|admin| admin.as_path() != common) {
        let link = registration_file(&admin.join("gitdir"))?;
        let target = admin.join(link.trim());
        ensure!(target.file_name().is_some_and(|name| name == ".git"), "invalid gitdir backlink");
        match target.canonicalize() {
            Ok(other) => ensure!(other != git, "another registration claims the checkout"),
            // The candidate's .git exists. An unrelated checkout may be offline, even while locked.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && target != git => {}
            Err(e) => return Err(e.into()),
        }
        check_head(admin, reference, heads)?;
    }
    Ok(())
}

fn inventory(path: &Path, count: usize) -> Result<std::collections::BTreeMap<PathBuf, bool>> {
    let mut files = std::collections::BTreeMap::new();
    let mut dirs = vec![path.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            if dir == path && entry.file_name() == ".git" {
                continue;
            }
            let file = entry.path();
            let meta = file.symlink_metadata()?;
            if meta.is_dir() {
                dirs.push(file);
                continue;
            }
            ensure!(meta.is_file(), "unsupported file at {}", file.display());
            #[cfg(unix)]
            let executable = {
                use std::os::unix::fs::PermissionsExt as _;
                meta.permissions().mode() & 0o100 != 0
            };
            #[cfg(not(unix))]
            let executable = false;
            ensure!(files.len() < count, "extra or missing files");
            files.insert(file.strip_prefix(path)?.to_owned(), executable);
        }
    }
    Ok(files)
}
