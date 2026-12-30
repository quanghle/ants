//! What worktrees take of the disk, and what the disk has left: the size of a directory tree as `du` counts it, and the
//! free space of the file system a path is on.
//!
//! The size walk is iterative, so a deep tree takes no stack, and reads one directory at a time, so it holds one open
//! directory however large the tree. It never follows a symbolic link (a link counts as itself), counts a file with
//! several hard links once (as a cargo `target/` has many), takes what a file allocates rather than its length (a sparse
//! file takes what it has written; Windows, which tells no more, counts lengths), and skips what vanishes under it, as
//! the temporary files of a build do.
//!
//! The newest write in a tree ([`newest_write`]) walks it the same way, telling whether a build output is in use.

use std::collections::HashSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

const CARGO_TAG: &str = "CACHEDIR.TAG";
const CARGO_SIGNATURE: &str = "Signature: 8a477f597d28d172789f06886806bc55";

/// What a size walk counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// Bytes allocated on disk.
    pub bytes: u64,
    /// Entries that could not be read for a reason other than being gone: not counted in `bytes`.
    pub unreadable: u64,
}

/// The space of one file system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Space {
    /// Which file system: paths with the same volume share their space.
    pub volume: String,
    /// Bytes the file system holds.
    pub total: u64,
    /// Bytes an unprivileged user may still take.
    pub free: u64,
}

impl Space {
    /// Whether less than `percent` of the file system is free, exactly: by cross-multiplication, never a rounded
    /// share.
    pub fn below(&self, percent: u8) -> bool {
        u128::from(self.free) * 100 < u128::from(self.total) * u128::from(percent)
    }

    /// The free share, in whole percent, rounded down; 0 for a file system with no size.
    pub fn free_percent(&self) -> u8 {
        let percent = (u128::from(self.free) * 100).checked_div(u128::from(self.total)).unwrap_or(0);
        u8::try_from(percent.min(100)).unwrap_or(100)
    }
}

/// The floor a file system's free space is held at: a share of it, and a size when one is set, whichever asks more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Floor {
    /// Whole percent of the file system.
    pub percent: u8,
    /// Bytes, when set.
    pub bytes: Option<u64>,
}

impl Floor {
    /// Whether `space` has less free than the share or the size asks; a file system with no size has no floor.
    pub fn breached(&self, space: &Space) -> bool {
        space.total > 0 && (space.below(self.percent) || self.bytes.is_some_and(|bytes| space.free < bytes))
    }
}

/// The bytes the tree at `path` takes on disk ([`Usage`]), measured in the blocking pool. Fails when `path` itself
/// cannot be read.
pub async fn measure(path: PathBuf) -> io::Result<Usage> {
    tokio::task::spawn_blocking(move || usage(&path)).await.map_err(io::Error::other)?
}

/// [`measure`], on the calling thread.
pub fn usage(path: &Path) -> io::Result<Usage> {
    let mut seen = HashSet::new();
    let mut usage = Usage::default();
    let root = std::fs::symlink_metadata(path)?;
    count(&root, &mut usage, &mut seen);
    if !root.is_dir() {
        return Ok(usage);
    }
    let mut pending = vec![path.to_owned()];
    let mut first = true;
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if first => return Err(e),
            Err(e) => {
                unread(&e, &mut usage);
                continue;
            }
        };
        first = false;
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    unread(&e, &mut usage);
                    continue;
                }
            };
            // The entry itself, never what a link points to.
            match entry.metadata() {
                Ok(meta) => {
                    count(&meta, &mut usage, &mut seen);
                    if meta.is_dir() {
                        pending.push(entry.path());
                    }
                }
                Err(e) => unread(&e, &mut usage),
            }
        }
    }
    Ok(usage)
}

/// When anything in the tree at `path` was last modified, the root included: the newest modification time among its
/// entries, links counted as themselves and never followed. Entries that cannot be read or vanish are skipped. Fails
/// when `path` itself cannot be read.
pub fn newest_write(path: &Path) -> io::Result<SystemTime> {
    let root = std::fs::symlink_metadata(path)?;
    let mut newest = root.modified()?;
    if !root.is_dir() {
        return Ok(newest);
    }
    let mut pending = vec![path.to_owned()];
    let mut first = true;
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if first => return Err(e),
            Err(_) => continue,
        };
        first = false;
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if let Ok(modified) = meta.modified() {
                newest = newest.max(modified);
            }
            if meta.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Ok(newest)
}

/// Whether `target` carries cargo's cache tag, never following a link.
pub(super) fn cargo_tag(target: &Path) -> bool {
    if !std::fs::symlink_metadata(target).is_ok_and(|meta| meta.is_dir()) {
        return false;
    }
    let tag = target.join(CARGO_TAG);
    if !std::fs::symlink_metadata(&tag).is_ok_and(|meta| meta.is_file()) {
        return false;
    }
    let Ok(file) = File::open(tag) else { return false };
    let mut first = String::new();
    BufReader::new(file).take((CARGO_SIGNATURE.len() + 2) as u64).read_line(&mut first).is_ok()
        && first.trim_end_matches(['\n', '\r']) == CARGO_SIGNATURE
}

/// Whether `target` has no recent write, collecting cargo's lock files unless a recent entry ends the walk early.
pub(super) fn cargo_idle(target: &Path, idle: Duration) -> io::Result<Option<Vec<PathBuf>>> {
    let since = SystemTime::now().checked_sub(idle).ok_or_else(|| io::Error::other("target idle precedes time"))?;
    let root = std::fs::symlink_metadata(target)?;
    if !root.is_dir() || root.modified()? > since {
        return Ok(None);
    }
    let mut pending = vec![target.to_owned()];
    let mut locks = Vec::new();
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound && dir != target => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let path = entry.path();
            let meta = match std::fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if meta.modified()? > since {
                return Ok(None);
            }
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() && entry.file_name() == ".cargo-lock" {
                locks.push(path);
            }
        }
    }
    Ok(Some(locks))
}

/// Delete a cargo output only when it is still idle and none of its build locks is held. The tag is deleted last, so
/// a sweep can finish an interrupted deletion; locks are released before deleting, as Windows cannot remove open files.
pub(super) fn delete_build_output(target: &Path, idle: Duration) -> io::Result<bool> {
    delete_build_output_if(target, idle, || Ok(false))
}

/// Like [`delete_build_output`], checking `keep` after the idle walk and locks, before releasing them and deleting.
pub(super) fn delete_build_output_if(
    target: &Path,
    idle: Duration,
    keep: impl FnOnce() -> io::Result<bool>,
) -> io::Result<bool> {
    delete_build_output_preserving(target, idle, None, keep)
}

/// Like [`delete_build_output_if`], preserving `marker` until all outputs and the Cargo tag are gone.
pub(super) fn delete_build_output_preserving(
    target: &Path,
    idle: Duration,
    marker: Option<&str>,
    keep: impl FnOnce() -> io::Result<bool>,
) -> io::Result<bool> {
    if !cargo_tag(target) {
        return Ok(false);
    }
    let Some(locks) = cargo_idle(target, idle)? else { return Ok(false) };
    let mut held = Vec::new();
    for path in locks {
        let file = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        match file.try_lock() {
            Ok(()) => held.push(file),
            Err(TryLockError::WouldBlock) => return Ok(false),
            Err(TryLockError::Error(e)) => return Err(e),
        }
    }
    if keep()? || !cargo_tag(target) {
        return Ok(false);
    }
    drop(held);
    remove_build_entries(target, marker, |path| {
        let meta = std::fs::symlink_metadata(path)?;
        if meta.is_dir() { std::fs::remove_dir_all(path) } else { std::fs::remove_file(path) }
    })?;
    std::fs::remove_file(target.join(CARGO_TAG))?;
    if let Some(marker) = marker {
        std::fs::remove_file(target.join(marker))?;
    }
    std::fs::remove_dir(target)?;
    Ok(true)
}

pub(super) fn remove_build_entries(
    target: &Path,
    marker: Option<&str>,
    mut remove: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    for entry in std::fs::read_dir(target)? {
        let entry = entry?;
        if entry.file_name() == CARGO_TAG || marker.is_some_and(|marker| entry.file_name() == marker) {
            continue;
        }
        remove(&entry.path())?;
    }
    Ok(())
}

fn unread(e: &io::Error, usage: &mut Usage) {
    if e.kind() != io::ErrorKind::NotFound {
        usage.unreadable += 1;
    }
}

#[cfg(unix)]
fn count(meta: &std::fs::Metadata, usage: &mut Usage, seen: &mut HashSet<(u64, u64)>) {
    use std::os::unix::fs::MetadataExt as _;
    if meta.nlink() > 1 && !meta.is_dir() && !seen.insert((meta.dev(), meta.ino())) {
        return;
    }
    usage.bytes = usage.bytes.saturating_add(meta.blocks().saturating_mul(512));
}

#[cfg(not(unix))]
fn count(meta: &std::fs::Metadata, usage: &mut Usage, _: &mut HashSet<(u64, u64)>) {
    usage.bytes = usage.bytes.saturating_add(meta.len());
}

/// The space of the file system `path` is on, read with one system call. The nearest directory above `path` that exists
/// is asked when `path` is not there yet.
pub fn space(path: &Path) -> io::Result<Space> {
    let mut at = path;
    while !at.is_dir() {
        match at.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => at = parent,
            _ => break,
        }
    }
    volume_space(at)
}

#[cfg(unix)]
fn volume_space(path: &Path) -> io::Result<Space> {
    use std::os::unix::fs::MetadataExt as _;
    let stat = rustix::fs::statvfs(path)?;
    let unit = if stat.f_frsize > 0 { stat.f_frsize } else { stat.f_bsize };
    Ok(Space {
        volume: std::fs::metadata(path)?.dev().to_string(),
        total: stat.f_blocks.saturating_mul(unit),
        free: stat.f_bavail.saturating_mul(unit),
    })
}

#[cfg(windows)]
fn volume_space(path: &Path) -> io::Result<Space> {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let path = std::path::absolute(path)?;
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    let (mut free, mut total) = (0u64, 0u64);
    // SAFETY: `wide` is NUL-terminated, `free` and `total` are writable u64s, and the total of free bytes for all users
    // is not asked for (null).
    let ok = unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &raw mut free, &raw mut total, std::ptr::null_mut()) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let volume = path.components().next().map(|c| c.as_os_str().to_string_lossy().to_ascii_uppercase());
    Ok(Space { volume: volume.unwrap_or_default(), total, free })
}

#[cfg(not(any(unix, windows)))]
fn volume_space(_: &Path) -> io::Result<Space> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "the free space of a disk is not read on this system"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        ants_test_support::scratch_dir(name).canonicalize().unwrap()
    }

    #[test]
    fn a_tree_counts_what_it_allocates() {
        let root = dir("disk-tree");
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("one"), vec![1u8; 100_000]).unwrap();
        std::fs::write(root.join("a/two"), vec![2u8; 300_000]).unwrap();
        std::fs::write(root.join("a/b/three"), b"x").unwrap();
        let got = usage(&root).unwrap();
        assert!(got.bytes >= 400_000 && got.bytes < 500_000, "{got:?}");
        assert_eq!(got.unreadable, 0);
        let one = usage(&root.join("one")).unwrap();
        assert!(one.bytes >= 100_000 && one.bytes < 200_000, "a file alone: {one:?}");
        assert!(usage(&root.join("missing")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn links_are_not_followed_and_hard_links_count_once() {
        let outside = dir("disk-outside");
        std::fs::write(outside.join("big"), vec![0u8; 2_000_000]).unwrap();
        let root = dir("disk-links");
        std::fs::write(root.join("file"), vec![1u8; 200_000]).unwrap();
        let alone = usage(&root).unwrap().bytes;
        std::os::unix::fs::symlink(&outside, root.join("to-dir")).unwrap();
        std::os::unix::fs::symlink(outside.join("big"), root.join("to-file")).unwrap();
        std::os::unix::fs::symlink(&root, root.join("loop")).unwrap();
        let linked = usage(&root).unwrap();
        assert!(linked.bytes < alone + 100_000, "followed a link: {} > {alone}", linked.bytes);
        assert_eq!(linked.unreadable, 0);
        std::fs::hard_link(root.join("file"), root.join("again")).unwrap();
        std::fs::hard_link(root.join("file"), root.join("thrice")).unwrap();
        let hard = usage(&root).unwrap().bytes;
        assert!(hard < linked.bytes + 50_000, "a hard link counted twice: {hard} vs {}", linked.bytes);
        std::fs::remove_file(root.join("loop")).unwrap();
        let top = usage(&root.join("to-dir"));
        assert!(top.unwrap().bytes < 100_000, "a link asked for is itself");
    }

    #[cfg(unix)]
    #[test]
    fn a_sparse_file_counts_what_it_has_written_and_ignored_files_count() {
        let root = dir("disk-sparse");
        let file = std::fs::File::create(root.join("sparse")).unwrap();
        file.set_len(50_000_000).unwrap();
        drop(file);
        std::fs::write(root.join(".gitignore"), "target/\n").unwrap();
        std::fs::create_dir(root.join("target")).unwrap();
        std::fs::write(root.join("target/out"), vec![7u8; 600_000]).unwrap();
        let got = usage(&root).unwrap().bytes;
        assert!(got >= 600_000, "an ignored file counts: {got}");
        assert!(got < 5_000_000, "a hole counted as bytes: {got}");
    }

    #[cfg(unix)]
    #[test]
    fn what_cannot_be_read_is_counted_apart_and_a_gone_file_is_not() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = dir("disk-unreadable");
        std::fs::create_dir(root.join("locked")).unwrap();
        std::fs::write(root.join("locked/f"), vec![1u8; 100_000]).unwrap();
        std::fs::write(root.join("open"), vec![1u8; 100_000]).unwrap();
        std::fs::set_permissions(root.join("locked"), std::fs::Permissions::from_mode(0o000)).unwrap();
        let got = usage(&root);
        std::fs::set_permissions(root.join("locked"), std::fs::Permissions::from_mode(0o755)).unwrap();
        let got = got.unwrap();
        // Run as root, nothing is locked.
        assert!(got.unreadable == 1 && got.bytes < 200_000 || got.unreadable == 0 && got.bytes >= 200_000, "{got:?}");
        assert!(usage(&root.join("open")).is_ok());
    }

    #[tokio::test]
    async fn measuring_runs_off_the_runtime() {
        let root = dir("disk-measure");
        std::fs::write(root.join("f"), vec![1u8; 10_000]).unwrap();
        assert_eq!(measure(root.clone()).await.unwrap(), usage(&root).unwrap());
    }

    #[test]
    fn the_space_of_a_disk_is_read_for_a_path_not_there_yet() {
        let root = dir("disk-space");
        let here = space(&root).unwrap();
        assert!(here.total > 0 && here.free <= here.total, "{here:?}");
        let missing = space(&root.join("no/such/dir")).unwrap();
        assert_eq!((missing.volume, missing.total), (here.volume.clone(), here.total));
        assert!(here.free_percent() <= 100);
    }

    #[cfg(unix)]
    #[test]
    fn newest_write_in_a_tree() {
        use std::fs::{File, FileTimes};
        use std::time::Duration;
        let old = SystemTime::now() - Duration::from_secs(7200);
        let set = |path: &Path, at: SystemTime| {
            File::open(path).unwrap().set_times(FileTimes::new().set_modified(at)).unwrap();
        };
        let root = dir("disk-newest");
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("a/b/deep"), b"x").unwrap();
        std::fs::write(root.join("top"), b"x").unwrap();
        let outside = dir("disk-newest-outside");
        std::fs::write(outside.join("fresh"), b"x").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
        // The link itself made old: `touch -h` sets a link's own time, which std cannot.
        let mut touch = std::process::Command::new("touch");
        assert!(touch.args(["-h", "-t", "202001010000"]).arg(root.join("link")).status().unwrap().success());
        for path in [root.join("top"), root.join("a/b/deep"), root.join("a/b"), root.join("a"), root.clone()] {
            set(&path, old);
        }
        let newest = newest_write(&root).unwrap();
        assert!(newest <= old + Duration::from_secs(1), "the link's target is not followed: {newest:?}");
        let now = SystemTime::now() - Duration::from_secs(1);
        set(&root.join("a/b/deep"), SystemTime::now());
        assert!(newest_write(&root).unwrap() >= now, "a deep write counts");
        assert!(newest_write(&root.join("missing")).is_err());
    }

    #[test]
    fn the_floor_is_exact() {
        let space = |free, total| Space { volume: String::new(), total, free };
        assert!(!space(15, 100).below(15) && space(14, 100).below(15));
        let total = 10_000_000_000_000_000_000;
        let edge = total / 100 * 15;
        assert!(!space(edge, total).below(15) && space(edge - 1, total).below(15), "products past u64 compare exactly");
        assert!(!space(0, 0).below(15), "no size, no floor");
        let gib = 1u64 << 30;
        let (share, size) = (Floor { percent: 15, bytes: None }, Floor { percent: 15, bytes: Some(50 * gib) });
        let roomy_share = space(40 * gib, 200 * gib);
        assert!(!share.breached(&roomy_share) && size.breached(&roomy_share), "20% free, but less than 50 GiB");
        let roomy_size = space(60 * gib, 1000 * gib);
        assert!(share.breached(&roomy_size) && size.breached(&roomy_size), "60 GiB free, but 6%");
        assert!(!size.breached(&space(50 * gib, 300 * gib)), "both held, the size exactly");
        assert!(size.breached(&space(50 * gib - 1, 300 * gib)));
        assert!(!size.breached(&space(0, 0)), "no size, no floor");
        assert!(!Floor { percent: 0, bytes: None }.breached(&space(1, 100)));
        assert_eq!(
            (space(62, 500).free_percent(), space(0, 0).free_percent(), space(9, 3).free_percent()),
            (12, 0, 100)
        );
    }
}
