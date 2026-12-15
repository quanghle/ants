//! Proof that every file left after Git lost a registration is already in the thread's commit.
//! The missing HEAD could have tracked even a file ignored on that branch. Never apply ignore rules,
//! clean filters or a replacement index to infer what the missing checkout tracked.

use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};

use super::{STATUS_TIMEOUT, Worktrees, run};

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
        tokio::task::spawn_blocking(move || unclaimed(&common, &root, &reference)).await?
    }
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
fn check_head(admin: &Path, reference: &str) -> Result<()> {
    let head = registration_file(&admin.join("HEAD"))?;
    if let Some(target) = head.strip_prefix("ref:") {
        ensure!(
            target.trim().starts_with("refs/heads/") && target.split_whitespace().count() == 1,
            "invalid symbolic HEAD"
        );
        ensure!(target.trim() != reference, "another checkout uses {reference}");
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
        ensure!(name != reference, "rebase uses {reference}");
        let updates = dir.join("update-refs");
        if present(&updates)? {
            let refs = registration_file(&updates)?;
            ensure!(!refs.lines().any(|line| line.trim() == reference), "rebase updates {reference}");
        }
    }
    let start = admin.join("BISECT_START");
    if present(&start)? || present(&admin.join("BISECT_LOG"))? {
        let name = registration_file(&start)?;
        ensure!(name.split_whitespace().count() == 1, "invalid bisect start");
        let short = reference.strip_prefix("refs/heads/").unwrap_or(reference);
        ensure!(name.trim() != short && name.trim() != reference, "bisect uses {reference}");
    }
    Ok(())
}

/// A surviving registration may claim either the directory or the now available thread branch.
fn unclaimed(common: &Path, path: &Path, reference: &str) -> Result<()> {
    check_head(common, reference)?;
    let git = path.join(".git").canonicalize()?;
    let entries = match fs::read_dir(common.join("worktrees")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let admin = entry?.path();
        let link = registration_file(&admin.join("gitdir"))?;
        let target = admin.join(link.trim());
        ensure!(target.file_name().is_some_and(|name| name == ".git"), "invalid gitdir backlink");
        match target.canonicalize() {
            Ok(other) => ensure!(other != git, "another registration claims the checkout"),
            // The candidate's .git exists. An unrelated checkout may be offline, even while locked.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && target != git => {}
            Err(e) => return Err(e.into()),
        }
        check_head(&admin, reference)?;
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
