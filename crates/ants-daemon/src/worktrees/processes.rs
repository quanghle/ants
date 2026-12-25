//! Processes working inside a checkout, including those detached from a harness. An unavailable listing never proves a
//! checkout idle. The caller supplies the identities of its own harness and helpers, which do not keep it.

use std::io;
use std::path::Path;

use super::state::{PROCESS_UNAVAILABLE, PROCESS_WORKING};

/// A process's ID and start time, in the platform's units; a reused ID is not the same process.
pub(crate) type Identity = (i32, u64);

/// A process of the daemon's user working in `worktree` or below it, other than `harnesses`. None only when the
/// listing and all relevant working directories were read unambiguously.
pub(crate) fn running(worktree: &Path, harnesses: &[Identity]) -> Result<Option<i32>, String> {
    let path = worktree.canonicalize().map_err(|e| format!("{}: {e}", worktree.display()))?;
    platform::running(&path, harnesses).map_err(|e| e.to_string())
}

pub(super) fn in_worktree(worktree: &Path, harnesses: &[Identity]) -> io::Result<Option<i32>> {
    running(worktree, harnesses).map_err(io::Error::other)
}

pub(super) fn checked(found: io::Result<Option<i32>>) -> Result<(), String> {
    match found {
        Ok(Some(pid)) => Err(format!("process {pid} {PROCESS_WORKING}")),
        Ok(None) => Ok(()),
        Err(e) => Err(unavailable(e)),
    }
}

pub(super) fn unavailable(reason: impl std::fmt::Display) -> String {
    format!("{PROCESS_UNAVAILABLE} {reason}")
}

pub(super) async fn guard(path: &Path, scan: fn(&Path) -> io::Result<Option<i32>>) -> Result<(), String> {
    let path = path.to_owned();
    let found = tokio::task::spawn_blocking(move || scan(&path))
        .await
        .map_err(io::Error::other)
        .and_then(std::convert::identity);
    checked(found)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn contains(cwd: std::path::PathBuf, worktree: &Path) -> bool {
    cwd.starts_with(worktree)
}

#[cfg(target_os = "linux")]
mod platform {
    use std::os::unix::fs::MetadataExt as _;

    use super::*;

    pub(super) fn running(worktree: &Path, harnesses: &[Identity]) -> io::Result<Option<i32>> {
        let uid = rustix::process::getuid().as_raw();
        let mut found = None;
        for entry in std::fs::read_dir("/proc")? {
            let entry = entry?;
            let Some(pid) = entry.file_name().to_str().and_then(|name| name.parse::<i32>().ok()) else { continue };
            let dir = entry.path();
            let metadata = match std::fs::metadata(&dir) {
                Ok(metadata) => metadata,
                Err(e) if gone(&e) => continue,
                Err(e) => return Err(e),
            };
            if metadata.uid() != uid {
                continue;
            }
            let stat = match std::fs::read(dir.join("stat")) {
                Ok(stat) => stat,
                Err(e) if gone(&e) => continue,
                Err(e) => return Err(e),
            };
            let fields = crate::process::stat_fields(&stat)
                .map(std::iter::Iterator::collect::<Vec<_>>)
                .ok_or_else(|| io::Error::other(format!("invalid /proc/{pid}/stat")))?;
            if fields.first() == Some(&"Z") {
                continue;
            }
            let start = fields
                .get(19)
                .and_then(|field| field.parse().ok())
                .ok_or_else(|| io::Error::other(format!("invalid /proc/{pid}/stat")))?;
            if harnesses.contains(&(pid, start)) {
                continue;
            }
            let cwd = match std::fs::read_link(dir.join("cwd")) {
                Ok(cwd) => cwd,
                Err(e) if gone(&e) => continue,
                // procfs hides this directory for same-user non-dumpable processes, such as sd-pam and ssh-agent.
                Err(e)
                    if e.raw_os_error() == Some(rustix::io::Errno::PERM.raw_os_error())
                        || e.raw_os_error() == Some(rustix::io::Errno::ACCESS.raw_os_error()) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            };
            if contains(cwd, worktree) {
                found.get_or_insert(pid);
            }
        }
        Ok(found)
    }

    fn gone(e: &io::Error) -> bool {
        e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error())
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::ffi::{CStr, OsStr, c_int};
    use std::os::unix::ffi::OsStrExt as _;
    use std::path::PathBuf;

    use super::*;

    pub(super) fn running(worktree: &Path, harnesses: &[Identity]) -> io::Result<Option<i32>> {
        let uid = rustix::process::getuid().as_raw();
        let mut found = None;
        for pid in pids()? {
            // SAFETY: proc_bsdinfo is plain integers, for which zero is a value.
            let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let size = c_int::try_from(std::mem::size_of_val(&info)).map_err(io::Error::other)?;
            // SAFETY: info is a proc_bsdinfo of size bytes.
            let got = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut info).cast(), size) };
            if got != size {
                let e = io::Error::last_os_error();
                if matches!(e.raw_os_error(), Some(libc::ESRCH)) {
                    continue;
                }
                if e.raw_os_error() == Some(libc::EPERM) {
                    // The full BSD record is private for other users; the short record still exposes the owner.
                    // SAFETY: proc_bsdshortinfo is plain integers and a fixed array.
                    let mut short: libc::proc_bsdshortinfo = unsafe { std::mem::zeroed() };
                    let size = c_int::try_from(std::mem::size_of_val(&short)).map_err(io::Error::other)?;
                    // SAFETY: short holds size bytes.
                    let got = unsafe {
                        libc::proc_pidinfo(pid, libc::PROC_PIDT_SHORTBSDINFO, 0, (&raw mut short).cast(), size)
                    };
                    if got == size && short.pbsi_uid != uid {
                        continue;
                    }
                    if got != size && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                        continue;
                    }
                }
                return Err(e);
            }
            if info.pbi_uid != uid || info.pbi_status == 5 {
                continue;
            }
            let start = info.pbi_start_tvsec.saturating_mul(1_000_000).saturating_add(info.pbi_start_tvusec);
            if harnesses.contains(&(pid, start)) {
                continue;
            }
            // SAFETY: proc_vnodepathinfo is plain integers, for which zero is a value.
            let mut info: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
            let size = c_int::try_from(std::mem::size_of_val(&info)).map_err(io::Error::other)?;
            // SAFETY: info is a proc_vnodepathinfo of size bytes.
            let got = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDVNODEPATHINFO, 0, (&raw mut info).cast(), size) };
            if got != size {
                let e = io::Error::last_os_error();
                if matches!(e.raw_os_error(), Some(libc::ESRCH)) {
                    continue;
                }
                return Err(e);
            }
            // SAFETY: vip_path is terminated by the kernel at most at the array's end.
            let path = unsafe { CStr::from_ptr(info.pvi_cdir.vip_path.as_ptr().cast()) };
            let cwd = PathBuf::from(OsStr::from_bytes(path.to_bytes()));
            if contains(cwd, worktree) {
                found.get_or_insert(pid);
            }
        }
        Ok(found)
    }

    fn pids() -> io::Result<Vec<i32>> {
        // SAFETY: with no buffer, proc_listallpids only counts the processes.
        let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
        if count < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut capacity = usize::try_from(count).map_err(io::Error::other)? + 64;
        for _ in 0..4 {
            let mut pids = vec![0; capacity];
            let size = c_int::try_from(std::mem::size_of_val(pids.as_slice())).map_err(io::Error::other)?;
            // SAFETY: pids holds size bytes.
            let listed = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), size) };
            if listed < 0 {
                return Err(io::Error::last_os_error());
            }
            let len = usize::try_from(listed).map_err(io::Error::other)?;
            if len < capacity {
                pids.truncate(len);
                return Ok(pids.into_iter().filter(|&pid| pid > 0).collect());
            }
            capacity *= 2;
        }
        Err(io::Error::other("the process list kept growing"))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;

    pub(super) fn running(_: &Path, _: &[Identity]) -> io::Result<Option<i32>> {
        Err(io::Error::other("process working directories are not available on this platform"))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};

    use super::*;

    #[test]
    fn a_non_utf8_process_name_neither_hides_its_checkout_nor_breaks_the_listing() {
        const CHILD: &str = "ANTS_TEST_WORKTREE_NON_UTF8_NAME";
        if std::env::var_os(CHILD).is_some() {
            use std::io::Write as _;

            std::fs::write(format!("/proc/{}/comm", std::process::id()), b"odd ) abcdefgh\xc3\xa9").unwrap();
            println!("ready");
            std::io::stdout().flush().unwrap();
            let mut line = String::new();
            BufReader::new(std::io::stdin()).read_line(&mut line).unwrap();
            assert_eq!(line, "done\n");
            return;
        }

        let dir = ants_test_support::scratch_dir("worktree-process-non-utf8");
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "worktrees::processes::tests::a_non_utf8_process_name_neither_hides_its_checkout_nor_breaks_the_listing", "--nocapture"])
            .env(CHILD, "1")
            .current_dir(&dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut child = Child(child);
        let pid = i32::try_from(child.0.id()).unwrap();
        let mut output = BufReader::new(child.0.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(output.read_line(&mut line).unwrap(), 0, "the child exited without being ready");
            if line.ends_with("ready\n") {
                break;
            }
        }
        let stat = std::fs::read(format!("/proc/{pid}/stat")).unwrap();
        assert!(stat.windows(b"odd ) abcdefgh\xc3".len()).any(|part| part == b"odd ) abcdefgh\xc3"));
        assert!(std::str::from_utf8(&stat).is_err(), "the kernel cut the multibyte name at 15 bytes");
        assert_eq!(running(&dir, &[]).unwrap(), Some(pid));
        let start = crate::harness::native::process_start(pid).expect("the native process table also sees the child");
        assert_eq!(running(&dir, &[(pid, start)]).unwrap(), None, "only the checkout's excluded process is there");
        assert_eq!(crate::harness::native::process_start(pid), Some(start));
        child.finish();
        std::fs::remove_dir_all(dir).unwrap();
    }

    struct Child(std::process::Child);

    impl Child {
        fn finish(&mut self) {
            use std::io::Write as _;
            if let Some(mut input) = self.0.stdin.take() {
                input.write_all(b"done\n").unwrap();
                assert!(self.0.wait().unwrap().success());
            }
        }
    }

    impl Drop for Child {
        fn drop(&mut self) {
            if self.0.stdin.is_some() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
}
