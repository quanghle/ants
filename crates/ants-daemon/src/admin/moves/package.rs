//! A moving ant's package: its home as one file, without its work ([`NOT_PACKED`]). It holds the home's directories,
//! regular files and symbolic links one after another, each as a JSON line ([`Entry`]) and, for a file, its bytes; what
//! else the home holds, such as a socket, is left out.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, BufRead as _, BufReader, BufWriter, Read, Write};
use std::path::{Component, Path, PathBuf};

use ants_proto::MovePackage;
use anyhow::{Context as _, Result, bail, ensure};
use data_encoding::HEXLOWER;
use ring::digest;
use serde::{Deserialize, Serialize};

/// What of a home does not travel, by its name there: the ant's work and its MCP endpoint, made anew, and the marker keeping the source
/// from serving it.
pub(super) const NOT_PACKED: [&str; 4] = ["worktrees", "mcp.json", "mcp.sock", crate::leaving::MARKER];

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Entry {
    /// Relative to the home, `/` between its components.
    path: String,
    #[serde(flatten)]
    kind: Kind,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Kind {
    Dir,
    File {
        size: u64,
        /// Its permission bits; 0 where the machine has none.
        mode: u32,
    },
    Link {
        to: String,
    },
}

/// Pack `home` into the file `dest`, which only its owner reads.
pub(super) fn pack(home: &Path, dest: &Path) -> Result<MovePackage> {
    crate::admin::add::write_secret(dest, "")?;
    let file = File::create(dest).with_context(|| format!("writing {}", dest.display()))?;
    let mut out = Hashing { inner: BufWriter::new(file), digest: digest::Context::new(&digest::SHA256), size: 0 };
    let mut names: Vec<_> = fs::read_dir(home)
        .and_then(|dir| dir.map(|entry| Ok(entry?.file_name())).collect::<io::Result<_>>())
        .with_context(|| format!("reading {}", home.display()))?;
    names.sort();
    for name in names {
        if NOT_PACKED.iter().all(|left| name != *left) {
            add(home, Path::new(&name), &mut out)?;
        }
    }
    let Hashing { inner, digest, size } = out;
    inner.into_inner()?.sync_all()?;
    Ok(MovePackage { size, sha256: HEXLOWER.encode(digest.finish().as_ref()) })
}

/// Add what is at `path` in `home` to the package `out`.
fn add(home: &Path, path: &Path, out: &mut impl Write) -> Result<()> {
    let full = home.join(path);
    let reading = || format!("reading {}", full.display());
    let meta = fs::symlink_metadata(&full).with_context(reading)?;
    let parts: Option<Vec<&str>> = path.iter().map(|part| part.to_str()).collect();
    let named = parts.with_context(|| format!("{} is not UTF-8", full.display()))?.join("/");
    let mut entry = |kind| -> Result<()> {
        serde_json::to_writer(&mut *out, &Entry { path: named.clone(), kind })?;
        Ok(out.write_all(b"\n")?)
    };
    if meta.is_dir() {
        entry(Kind::Dir)?;
        let mut names: Vec<_> = fs::read_dir(&full)
            .and_then(|dir| dir.map(|entry| Ok(entry?.file_name())).collect::<io::Result<_>>())
            .with_context(reading)?;
        names.sort();
        for name in names {
            add(home, &path.join(name), out)?;
        }
    } else if meta.is_file() {
        entry(Kind::File { size: meta.len(), mode: mode(&meta) })?;
        let copied = io::copy(&mut File::open(&full).with_context(reading)?.take(meta.len()), out)?;
        ensure!(copied == meta.len(), "{} changed while being packed", full.display());
    } else if meta.is_symlink() {
        let to = fs::read_link(&full).with_context(reading)?;
        entry(Kind::Link { to: to.to_str().with_context(|| format!("{} is not UTF-8", to.display()))?.to_owned() })?;
    }
    Ok(())
}

/// Check that `file` is the whole of `package`.
pub(super) fn check(file: &Path, package: &MovePackage) -> Result<()> {
    let mut out = Hashing { inner: io::sink(), digest: digest::Context::new(&digest::SHA256), size: 0 };
    io::copy(&mut File::open(file)?, &mut out).with_context(|| format!("reading {}", file.display()))?;
    let found = MovePackage { size: out.size, sha256: HEXLOWER.encode(out.digest.finish().as_ref()) };
    ensure!(found == *package, "the package fetched is not the one sent: {found:?}, not {package:?}");
    Ok(())
}

/// Restore the package `file`, checked, as the home `home`, which holds nothing yet. Nothing is written outside it.
pub(super) fn unpack(file: &Path, home: &Path) -> Result<()> {
    if fs::read_dir(home).is_ok_and(|mut dir| dir.next().is_some()) {
        bail!("the home {} holds files already", home.display());
    }
    fs::create_dir_all(home).with_context(|| format!("creating {}", home.display()))?;
    let mut package = BufReader::new(File::open(file).with_context(|| format!("reading {}", file.display()))?);
    let mut dirs = BTreeSet::from([PathBuf::new()]);
    let mut line = Vec::new();
    loop {
        line.clear();
        if package.read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        let Entry { path: named, kind } = serde_json::from_slice(&line).context("reading the package")?;
        let path = PathBuf::from(&named);
        // Its directory being one made here, no link of the package leads out of the home.
        let inside = path.components().all(|part| matches!(part, Component::Normal(_)));
        if !inside || !path.parent().is_some_and(|dir| dirs.contains(dir)) {
            bail!("the package holds {named:?}, which is in none of its directories");
        }
        let full = home.join(&path);
        let writing = || format!("writing {}", full.display());
        match kind {
            Kind::Dir => {
                fs::create_dir(&full).with_context(writing)?;
                dirs.insert(path);
            }
            Kind::File { size, mode } => {
                let mut out = File::create_new(&full).with_context(writing)?;
                let copied = io::copy(&mut (&mut package).take(size), &mut out).with_context(writing)?;
                ensure!(copied == size, "the package ends within {named:?}");
                set_mode(&out, mode).with_context(writing)?;
            }
            Kind::Link { to } => link(&to, &full).with_context(writing)?,
        }
    }
}

#[cfg(unix)]
fn mode(meta: &fs::Metadata) -> u32 {
    std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o777
}

#[cfg(not(unix))]
fn mode(_: &fs::Metadata) -> u32 {
    0
}

#[cfg(unix)]
fn set_mode(file: &File, mode: u32) -> io::Result<()> {
    if mode == 0 {
        return Ok(());
    }
    file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(mode & 0o777))
}

#[cfg(not(unix))]
#[expect(clippy::unnecessary_wraps, reason = "the same signature everywhere")]
fn set_mode(_: &File, _: u32) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn link(to: &str, at: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(to, at)
}

/// Links are left out where making one needs a privilege.
#[cfg(not(unix))]
#[expect(clippy::unnecessary_wraps, reason = "the same signature everywhere")]
fn link(_: &str, _: &Path) -> io::Result<()> {
    Ok(())
}

/// Counts and hashes what is written through it.
struct Hashing<W> {
    inner: W,
    digest: digest::Context,
    size: u64,
}

impl<W: Write> Write for Hashing<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.digest.update(&bytes[..written]);
        self.size += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_home_travels_without_its_work() {
        let dir = ants_test_support::scratch_dir("move-package");
        let (home, file, new) = (dir.join("home"), dir.join("package"), dir.join("new"));
        fs::create_dir_all(home.join("memories/empty")).unwrap();
        fs::create_dir_all(home.join("worktrees/t1")).unwrap();
        fs::write(home.join("memories/a.md"), "one\ntwo").unwrap();
        fs::write(home.join("mcp.json"), "{}").unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("a.md", home.join("memories/b.md")).unwrap();
            let secret = home.join("secret");
            fs::write(&secret, "s").unwrap();
            fs::set_permissions(&secret, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
        }
        let package = pack(&home, &file).unwrap();
        assert_eq!(package.size, fs::metadata(&file).unwrap().len());
        check(&file, &package).unwrap();
        unpack(&file, &new).unwrap();
        assert_eq!(fs::read_to_string(new.join("memories/a.md")).unwrap(), "one\ntwo");
        assert!(
            new.join("memories/empty").is_dir() && !new.join("worktrees").exists() && !new.join("mcp.json").exists()
        );
        #[cfg(unix)]
        {
            assert_eq!(fs::read_link(new.join("memories/b.md")).unwrap(), Path::new("a.md"));
            assert_eq!(mode(&fs::metadata(new.join("secret")).unwrap()), 0o600);
        }
        assert!(unpack(&file, &new).is_err(), "never over a home in use");

        let mut bytes = fs::read(&file).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&file, bytes).unwrap();
        check(&file, &package).unwrap_err();
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_package_writes_nothing_outside_the_home() {
        let dir = ants_test_support::scratch_dir("move-package-outside");
        let (file, home) = (dir.join("package"), dir.join("home"));
        let link = r#"{"path":"out","kind":"link","to":".."}"#;
        let entries = [
            r#"{"path":"../x","kind":"file","size":0,"mode":0}"#.to_owned(),
            r#"{"path":"/x","kind":"file","size":0,"mode":0}"#.to_owned(),
            format!("{link}\n{}", r#"{"path":"out/x","kind":"file","size":0,"mode":0}"#),
            format!("{link}\n{}", r#"{"path":"out","kind":"file","size":0,"mode":0}"#),
        ];
        for entry in entries {
            fs::write(&file, format!("{entry}\n")).unwrap();
            assert!(unpack(&file, &home).is_err(), "{entry}");
            assert!(!dir.join("x").exists());
            fs::remove_dir_all(&home).unwrap();
        }
        fs::remove_dir_all(dir).unwrap();
    }
}
