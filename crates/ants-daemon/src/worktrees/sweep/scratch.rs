//! Cargo outputs routed here by external `scripts/check.sh` checkouts, outside the ants' worktrees.

use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::disk;

const MARKER: &str = ".ants-checkout";

/// The default root, never an `ANTS_SCRATCH_TARGETS` override: a different root is not swept.
pub(super) fn root() -> Option<PathBuf> {
    std::env::var_os("ANTS_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::home_dir().map(|home| home.join(".ants")))
        .map(|home| home.join("scratch-targets"))
}

/// POSIX cksum of the checkout's path bytes, matching `scripts/check.sh`.
pub(super) fn hash(path: &Path) -> u32 {
    let bytes = path.as_os_str().as_encoded_bytes();
    let mut crc = 0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte) << 24;
        for _ in 0..8 {
            crc = (crc << 1) ^ if crc & 0x8000_0000 != 0 { 0x04c1_1db7 } else { 0 };
        }
    }
    let mut length = bytes.len();
    while length != 0 {
        crc ^= ((length & 0xff) as u32) << 24;
        for _ in 0..8 {
            crc = (crc << 1) ^ if crc & 0x8000_0000 != 0 { 0x04c1_1db7 } else { 0 };
        }
        length >>= 8;
    }
    !crc
}

/// One child for a checkout, ordered by the newest write anywhere in it, never by its name alone.
#[derive(Debug)]
pub(super) struct Target {
    pub path: PathBuf,
    pub checkout: PathBuf,
    pub newest: SystemTime,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Checkout {
    Present,
    Gone,
}

fn metadata(path: &Path) -> io::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn real_dir(path: &Path) -> io::Result<bool> {
    Ok(metadata(path)?.is_some_and(|meta| meta.is_dir()))
}

pub(super) fn checkout_present(path: &Path) -> io::Result<Option<Checkout>> {
    let Some(meta) = metadata(path)? else { return Ok(Some(Checkout::Gone)) };
    if !meta.is_dir() {
        return Ok(None);
    }
    match path.canonicalize() {
        Ok(canonical) if canonical == path => Ok(Some(Checkout::Present)),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Some(Checkout::Gone)),
        Err(e) => Err(e),
    }
}

fn checkout(path: &Path) -> io::Result<Option<PathBuf>> {
    if !real_dir(path)? {
        return Ok(None);
    }
    let marker = path.join(MARKER);
    if !metadata(&marker)?.is_some_and(|meta| meta.is_file()) {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    std::fs::File::open(marker)?.take(4097).read_to_end(&mut bytes)?;
    if bytes.len() > 4096 {
        return Ok(None);
    }
    let Some(bytes) = bytes.strip_suffix(b"\n") else { return Ok(None) };
    if bytes.is_empty() || bytes.contains(&b'\n') || bytes.contains(&b'\0') {
        return Ok(None);
    }
    #[cfg(unix)]
    let checkout = {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt as _;
        PathBuf::from(OsStr::from_bytes(bytes))
    };
    #[cfg(not(unix))]
    let checkout = {
        let Ok(value) = std::str::from_utf8(bytes) else { return Ok(None) };
        PathBuf::from(value)
    };
    if !checkout.is_absolute() {
        return Ok(None);
    }
    let Some(base) = checkout.file_name() else { return Ok(None) };
    let mut name = base.to_os_string();
    name.push(format!("-{:08x}", hash(&checkout)));
    if path.file_name() != Some(name.as_os_str()) {
        return Ok(None);
    }
    if checkout_present(&checkout)?.is_none() {
        return Ok(None);
    }
    Ok(Some(checkout))
}

/// An interrupted deletion can leave just the marker after removing the tag; only that exact, real layout is safe.
fn marker_only(path: &Path) -> io::Result<bool> {
    if !real_dir(path)? || checkout(path)?.is_none() {
        return Ok(false);
    }
    let mut entries = std::fs::read_dir(path)?;
    if entries.next().transpose()?.is_none_or(|entry| entry.file_name() != MARKER) {
        return Ok(false);
    }
    match entries.next() {
        None => Ok(true),
        Some(entry) => {
            entry?;
            Ok(false)
        }
    }
}

pub(super) fn targets(root: &Path) -> io::Result<Vec<Target>> {
    if !real_dir(root)? {
        return Ok(Vec::new());
    }
    let mut targets = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        let candidate = || -> io::Result<Option<Target>> {
            let Some(checkout) = checkout(&path)? else { return Ok(None) };
            if !disk::cargo_tag(&path) && !marker_only(&path)? {
                return Ok(None);
            }
            Ok(Some(Target { path: path.clone(), checkout, newest: disk::newest_write(&path)? }))
        };
        match candidate() {
            Ok(Some(target)) => targets.push(target),
            Ok(None) => {}
            Err(e) => tracing::warn!(path = %path.display(), error = %e, "reading a scratch Cargo target"),
        }
    }
    targets.sort_by(|a, b| (a.newest, &a.path).cmp(&(b.newest, &b.path)));
    Ok(targets)
}

/// Recheck the paths and marker before deletion, never following a changed link.
pub(super) fn valid(root: &Path, target: &Target) -> io::Result<bool> {
    if !real_dir(root)? || target.path.parent() != Some(root) {
        return Ok(false);
    }
    Ok(checkout(&target.path)?.as_ref() == Some(&target.checkout))
}

pub(super) fn delete(
    target: &Path,
    idle: std::time::Duration,
    keep: impl FnOnce() -> io::Result<bool>,
) -> io::Result<bool> {
    if disk::cargo_tag(target) {
        return disk::delete_build_output_preserving(target, idle, Some(MARKER), keep);
    }
    if !marker_only(target)?
        || disk::newest_write(target)?
            > SystemTime::now().checked_sub(idle).ok_or_else(|| io::Error::other("target idle precedes time"))?
        || keep()?
        || !marker_only(target)?
    {
        return Ok(false);
    }
    std::fs::remove_file(target.join(MARKER))?;
    std::fs::remove_dir(target)?;
    Ok(true)
}

#[cfg(test)]
mod tests;
