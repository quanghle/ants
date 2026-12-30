//! The Cargo targets of Git checkouts under Copilot review sessions, and the processes using those sessions.

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Path, PathBuf};

/// A checkout's target below `<session>/files/<checkout>/target`, ordered by its last write to the target directory.
/// Neither a session, its `files` directory nor a checkout is followed through a link; only a Git checkout qualifies.
pub(super) fn targets(root: &Path) -> io::Result<Vec<(OsString, PathBuf, PathBuf)>> {
    if !store(root)? {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    for session in std::fs::read_dir(root)? {
        let session = match session {
            Ok(session) => session,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let Some(meta) = known(&session.path()) else { continue };
        if !meta.is_dir() {
            continue;
        }
        let files = session.path().join("files");
        let Some(meta) = known(&files) else { continue };
        if !meta.is_dir() {
            continue;
        }
        let entries = match read(&files) {
            Ok(entries) => entries,
            Err(e) => {
                tracing::warn!(path = %files.display(), error = %e, "reading a Copilot session's checkouts");
                continue;
            }
        };
        for checkout in entries {
            let checkout = match checkout {
                Ok(checkout) => checkout.path(),
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let Some(meta) = known(&checkout) else { continue };
            if !meta.is_dir() {
                continue;
            }
            let Some(marker) = known(&checkout.join(".git")) else { continue };
            if !marker.is_dir() && !marker.is_file() {
                continue;
            }
            let target = checkout.join("target");
            let Some(meta) = known(&target) else { continue };
            if meta.is_dir() {
                let modified = match meta.modified() {
                    Ok(modified) => modified,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => {
                        tracing::warn!(path = %target.display(), error = %e, "reading a Copilot session's cargo target");
                        continue;
                    }
                };
                found.push((modified, session.file_name(), checkout, target));
            }
        }
    }
    found.sort_by(|a, b| (a.0, &a.3).cmp(&(b.0, &b.3)));
    Ok(found.into_iter().map(|(_, session, checkout, target)| (session, checkout, target)).collect())
}

fn metadata(path: &Path) -> io::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn known(path: &Path) -> Option<std::fs::Metadata> {
    match metadata(path) {
        Ok(meta) => meta,
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "reading a Copilot session checkout path");
            None
        }
    }
}

fn read(path: &Path) -> io::Result<impl Iterator<Item = io::Result<std::fs::DirEntry>>> {
    match std::fs::read_dir(path) {
        Ok(entries) => Ok(Some(entries).into_iter().flatten()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None.into_iter().flatten()),
        Err(e) => Err(e),
    }
}

fn store(root: &Path) -> io::Result<bool> {
    if let Some(parent) = root.parent()
        && !metadata(parent)?.is_some_and(|meta| meta.is_dir())
    {
        return Ok(false);
    }
    Ok(metadata(root)?.is_some_and(|meta| meta.is_dir()))
}

/// Check the path again without following links: the checkout or an ancestor could have changed since it was listed.
pub(super) fn checkout(root: &Path, session: &OsStr, checkout: &Path) -> io::Result<bool> {
    let session = root.join(session);
    let files = session.join("files");
    if checkout.parent() != Some(files.as_path()) {
        return Ok(false);
    }
    if !store(root)? {
        return Ok(false);
    }
    for dir in [&session, &files, checkout] {
        if !metadata(dir)?.is_some_and(|meta| meta.is_dir()) {
            return Ok(false);
        }
    }
    Ok(metadata(&checkout.join(".git"))?.is_some_and(|meta| meta.is_dir() || meta.is_file()))
}

/// The checkout is a Git root itself, not a directory inside another checkout or a Git worktree configuration
/// pointing outside it.
pub(super) async fn git_root(checkout: &Path) -> bool {
    let Ok(top) = crate::process::git(checkout, ["rev-parse", "--show-toplevel"]).await else { return false };
    let (Ok(top), Ok(checkout)) = (Path::new(top.trim()).canonicalize(), checkout.canonicalize()) else {
        return false;
    };
    top == checkout
}

pub(super) async fn safe(
    root: &Path,
    session: &OsStr,
    checkout: &Path,
    target: &Path,
    idle: std::time::Duration,
) -> bool {
    if !matches!(self::checkout(root, session, checkout), Ok(true)) || !git_root(checkout).await {
        return false;
    }
    let Some(verified) = super::build_output(checkout).await.filter(|found| found == target) else { return false };
    matches!(tokio::task::spawn_blocking(move || super::disk::cargo_idle(&verified, idle)).await, Ok(Ok(Some(_))))
}

pub(super) async fn processes(root: &Path, using: &super::UsingSessions) -> Option<HashSet<OsString>> {
    let (at, using) = (root.to_owned(), using.clone());
    match tokio::task::spawn_blocking(move || using(&at)).await {
        Ok(Ok(used)) => Some(used),
        result => {
            tracing::warn!(root = %root.display(), error = ?result, "keeping Copilot session cargo outputs: processes could not be read");
            None
        }
    }
}

/// Whether an `inuse.<pid>.*` entry holds a live PID, even when Copilot's CWD is elsewhere. Unreadable or
/// malformed entries and PIDs that cannot be judged fail closed; only a missing PID is stale.
pub(super) fn locked(session: &Path, pid: &dyn Fn(u32) -> io::Result<bool>) -> io::Result<bool> {
    let mut live = false;
    for entry in std::fs::read_dir(session)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(marker) = name.strip_prefix("inuse.") else { continue };
        let value = marker
            .split_once('.')
            .filter(|(pid, _)| !pid.is_empty() && pid.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|(pid, _)| pid.parse::<i32>().ok())
            .filter(|&pid| pid > 0);
        let value = value.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid Copilot session lock {}", entry.path().display()),
            )
        })?;
        if pid(value.cast_unsigned())? {
            live = true;
        }
    }
    Ok(live)
}

pub(super) fn held(session: &Path, pid: &super::SessionPid) -> bool {
    locked(session, pid.as_ref()).unwrap_or_else(|e| {
        tracing::warn!(session = %session.display(), error = %e, "keeping Copilot session cargo outputs: locks could not be judged");
        true
    })
}

/// PID existence, whatever the process runs or who owns it: only ESRCH is stale.
pub(super) fn pid_alive(pid: u32) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use rustix::io::Errno;
        let pid = rustix::process::Pid::from_raw(i32::try_from(pid).map_err(io::Error::other)?)
            .ok_or_else(|| io::Error::other("invalid Copilot session PID"))?;
        match rustix::process::test_kill_process(pid) {
            Ok(()) | Err(Errno::PERM) => Ok(true),
            Err(Errno::SRCH) => Ok(false),
            Err(e) => Err(io::Error::from_raw_os_error(e.raw_os_error())),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        Err(io::Error::new(io::ErrorKind::Unsupported, "this platform cannot check Copilot session processes"))
    }
}

/// The session IDs in `root` whose directory a process of the daemon's user currently works in (including descendants
/// and detached commands). Failure never implies idle.
pub(super) fn using(root: &Path) -> io::Result<HashSet<OsString>> {
    let canonical = root.canonicalize()?;
    let mut used = HashSet::new();
    for cwd in directories()? {
        if let Some(session) = session_of(root, &cwd).or_else(|| session_of(&canonical, &cwd)) {
            used.insert(session.to_owned());
        }
    }
    Ok(used)
}

fn session_of<'a>(root: &Path, cwd: &'a Path) -> Option<&'a OsStr> {
    let mut path = cwd.strip_prefix(root).ok()?.components();
    match path.next()? {
        std::path::Component::Normal(session) => Some(session),
        _ => None,
    }
}

#[cfg(target_os = "linux")]
fn directories() -> io::Result<Vec<PathBuf>> {
    directories_in(Path::new("/proc"), rustix::process::getuid().as_raw())
}

#[cfg(target_os = "linux")]
fn directories_in(root: &Path, uid: u32) -> io::Result<Vec<PathBuf>> {
    let mut directories = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_name().to_str().and_then(|pid| pid.parse::<u32>().ok()).is_none() {
            continue;
        }
        let path = entry.path();
        if let Some(cwd) =
            process_directory(&path, uid, |path| std::fs::metadata(path), |path| std::fs::read_link(path.join("cwd")))?
        {
            directories.push(cwd);
        }
    }
    Ok(directories)
}

#[cfg(target_os = "linux")]
fn process_directory(
    path: &Path,
    uid: u32,
    metadata: impl FnOnce(&Path) -> io::Result<std::fs::Metadata>,
    cwd: impl FnOnce(&Path) -> io::Result<PathBuf>,
) -> io::Result<Option<PathBuf>> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = match metadata(path) {
        Ok(meta) => meta,
        Err(e) if gone(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    if meta.uid() != uid {
        return Ok(None);
    }
    match cwd(path) {
        Ok(cwd) => Ok(Some(cwd)),
        Err(e) if gone(&e) => Ok(None),
        // procfs hides cwd for same-user non-dumpable processes (for example ssh-agent).
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(target_os = "linux")]
fn gone(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error())
}

#[cfg(target_os = "macos")]
fn directories() -> io::Result<Vec<PathBuf>> {
    use std::ffi::{CStr, OsStr, c_int};
    use std::os::unix::ffi::OsStrExt as _;
    const ZOMBIE: u32 = 5;
    // SAFETY: no buffer is given when asking how many PIDs exist.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut pids = vec![0; usize::try_from(count).unwrap_or(0).saturating_add(64)];
    loop {
        let size = c_int::try_from(std::mem::size_of_val(pids.as_slice())).map_err(io::Error::other)?;
        // SAFETY: the buffer holds `size` bytes.
        let listed = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), size) };
        if listed < 0 {
            return Err(io::Error::last_os_error());
        }
        let listed = usize::try_from(listed).map_err(io::Error::other)?;
        if listed < pids.len() {
            pids.truncate(listed);
            break;
        }
        pids.resize(pids.len().saturating_mul(2), 0);
    }
    let uid = rustix::process::getuid().as_raw();
    let mut directories = Vec::new();
    for pid in pids.into_iter().filter(|&pid| pid > 0) {
        // SAFETY: proc_bsdinfo is plain integers, for which zero is a value.
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let size = c_int::try_from(std::mem::size_of_val(&info)).map_err(io::Error::other)?;
        // SAFETY: the output is a proc_bsdinfo of `size` bytes.
        let got = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut info).cast(), size) };
        if got != size {
            let error = io::Error::last_os_error();
            if matches!(error.raw_os_error(), Some(libc::ESRCH | libc::EPERM)) {
                continue;
            }
            return Err(error);
        }
        if info.pbi_uid != uid || info.pbi_status == ZOMBIE {
            continue;
        }
        // SAFETY: proc_vnodepathinfo is plain integers, for which zero is a value.
        let mut path: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
        let size = c_int::try_from(std::mem::size_of_val(&path)).map_err(io::Error::other)?;
        // SAFETY: the output is a proc_vnodepathinfo of `size` bytes.
        let got = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDVNODEPATHINFO, 0, (&raw mut path).cast(), size) };
        if got != size {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                continue;
            }
            return Err(error);
        }
        // SAFETY: the kernel writes a NUL-terminated path in the fixed array.
        let cwd = unsafe { CStr::from_ptr(path.pvi_cdir.vip_path.as_ptr().cast()) };
        directories.push(PathBuf::from(OsStr::from_bytes(cwd.to_bytes())));
    }
    Ok(directories)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn directories() -> io::Result<Vec<PathBuf>> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "this platform cannot check processes using Copilot sessions"))
}

#[cfg(test)]
mod tests;
