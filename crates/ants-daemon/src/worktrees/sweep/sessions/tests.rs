//! Copilot session checkout discovery and process detection for safe Cargo target reclaim.

use std::fs;

use super::*;

#[test]
fn discovers_only_real_git_checkouts_under_session_files() {
    let root = ants_test_support::scratch_dir("sweep-session-discovery");
    let checkout = root.join("session/files/checkout");
    fs::create_dir_all(checkout.join("target")).unwrap();
    fs::create_dir(checkout.join(".git")).unwrap();
    fs::write(root.join("session/history"), "history").unwrap();
    fs::write(root.join("session/files/notes"), "notes").unwrap();
    fs::create_dir_all(root.join("session/files/not-git/target")).unwrap();
    fs::create_dir_all(root.join("other/checkout/target")).unwrap();
    fs::create_dir(root.join("other/checkout/.git")).unwrap();
    fs::create_dir_all(root.join("session/files/linked/.git")).unwrap();
    assert_eq!(targets(&root).unwrap(), [(OsString::from("session"), checkout.clone(), checkout.join("target"))]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink("linked", root.join("session/files/link")).unwrap();
        symlink("session", root.join("linked-session")).unwrap();
        symlink(checkout.join("target"), root.join("session/files/linked/target")).unwrap();
        assert_eq!(targets(&root).unwrap(), [(OsString::from("session"), checkout.clone(), checkout.join("target"))]);
    }
    fs::remove_dir_all(&root).unwrap();
}

#[cfg(unix)]
#[test]
fn a_linked_copilot_store_parent_is_never_followed() {
    let root = ants_test_support::scratch_dir("sweep-session-parent");
    let outside = root.join("outside");
    let checkout = outside.join("session-state/session/files/checkout");
    fs::create_dir_all(checkout.join("target")).unwrap();
    fs::create_dir(checkout.join(".git")).unwrap();
    std::os::unix::fs::symlink(&outside, root.join(".copilot")).unwrap();
    let linked = root.join(".copilot/session-state");
    assert!(targets(&linked).unwrap().is_empty());
    assert!(!super::checkout(&linked, OsStr::new("session"), &linked.join("session/files/checkout")).unwrap());
    fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn only_the_git_root_itself_is_an_external_checkout() {
    let Some(repo) = crate::test_support::repo("sweep-session-git-root") else { return };
    assert!(git_root(&repo).await);
    assert!(!git_root(&repo.join("sub")).await);
    fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[test]
fn copilot_session_locks_distinguish_live_stale_and_unknown_pids() {
    let root = ants_test_support::scratch_dir("sweep-session-copilot-locks");
    let session = root.join("session");
    fs::create_dir(&session).unwrap();
    let lock = session.join("inuse.42.lock");
    fs::write(&lock, "42").unwrap();
    assert!(
        locked(&session, &|pid| {
            assert_eq!(pid, 42);
            Ok(true)
        })
        .unwrap()
    );
    assert!(!locked(&session, &|_| Ok(false)).unwrap());
    assert!(locked(&session, &|_| Err(io::Error::other("cannot judge pid"))).is_err());
    fs::remove_file(&lock).unwrap();
    fs::write(session.join("inuse.42.hold"), "").unwrap();
    assert!(locked(&session, &|_| Ok(true)).unwrap());
    fs::remove_file(session.join("inuse.42.hold")).unwrap();
    fs::write(session.join("inuse.invalid.lock"), "invalid").unwrap();
    assert!(locked(&session, &|_| Ok(false)).is_err());
    assert!(locked(&session.join("missing"), &|_| Ok(false)).is_err());
    fs::remove_dir_all(&root).unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_pid_reused_by_another_executable_is_live_until_it_exits() {
    assert!(pid_alive(std::process::id()).unwrap());
    let mut child = std::process::Command::new("sh")
        .args(["-c", "read line || true"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(pid_alive(pid).unwrap());
    drop(child.stdin.take());
    assert!(child.wait().unwrap().success());
    assert!(!pid_alive(pid).unwrap());
}

#[cfg(unix)]
#[test]
fn a_linked_cargo_tag_is_never_followed_or_deleted() {
    let root = ants_test_support::scratch_dir("sweep-session-cargo-tag");
    let target = root.join("target");
    fs::create_dir(&target).unwrap();
    fs::write(target.join("output"), "build output").unwrap();
    let outside = root.join("outside");
    fs::write(&outside, "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
    std::os::unix::fs::symlink(&outside, target.join("CACHEDIR.TAG")).unwrap();
    assert!(!crate::worktrees::disk::cargo_tag(&target));
    assert!(!crate::worktrees::disk::delete_build_output(&target, std::time::Duration::from_secs(1)).unwrap());
    assert!(target.join("CACHEDIR.TAG").is_symlink() && outside.exists() && target.join("output").exists());
    fs::remove_dir_all(&root).unwrap();
}

#[cfg(unix)]
#[test]
fn a_process_using_any_directory_of_a_session_keeps_it() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    let root = ants_test_support::scratch_dir("sweep-session-process");
    let session = root.join("session/files/checkout");
    fs::create_dir_all(&session).unwrap();
    fs::create_dir(root.join("other")).unwrap();
    assert!(!using(&root).unwrap().contains(&OsString::from("session")));
    let mut child = Command::new("sh")
        .args(["-c", "printf 'ready\\n'; read line"])
        .current_dir(&session)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready).unwrap();
    assert_eq!(ready, "ready\n");
    assert!(using(&root).unwrap().contains(&OsString::from("session")));
    assert!(!using(&root).unwrap().contains(&OsString::from("other")));
    writeln!(child.stdin.take().unwrap(), "done").unwrap();
    assert!(child.wait().unwrap().success());
    assert!(!using(&root).unwrap().contains(&OsString::from("session")));
    fs::remove_dir_all(&root).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn linux_process_inspection_skips_only_known_same_user_denied_cwds_and_gone_processes() {
    use std::os::unix::fs::{MetadataExt as _, symlink};

    let root = ants_test_support::scratch_dir("sweep-session-process-errors");
    let process = root.join("1");
    fs::create_dir(&process).unwrap();
    let uid = fs::metadata(&process).unwrap().uid();
    let checkout = root.join("session/files/checkout");
    symlink(&checkout, process.join("cwd")).unwrap();
    assert_eq!(directories_in(&root, uid).unwrap(), [checkout]);
    assert!(directories_in(&root, uid.wrapping_add(1)).unwrap().is_empty());
    assert_eq!(directories_in(&root.join("missing"), uid).unwrap_err().kind(), io::ErrorKind::NotFound);

    let denied = |code| io::Error::from_raw_os_error(code);
    for code in [libc::EACCES, libc::EPERM] {
        assert!(
            process_directory(&process, uid, |path| fs::metadata(path), |_| Err(denied(code))).unwrap().is_none(),
            "a known same-user process can hide its cwd"
        );
        assert_eq!(
            process_directory(&process, uid, |_| Err(denied(code)), |_| panic!("cwd after unreadable metadata"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied,
            "an unidentifiable process cannot prove idle"
        );
    }
    assert!(
        process_directory(&process, uid, |_| Err(denied(libc::ENOENT)), |_| panic!("cwd after missing process"))
            .unwrap()
            .is_none()
    );
    for code in [libc::ENOENT, libc::ESRCH] {
        assert!(process_directory(&process, uid, |path| fs::metadata(path), |_| Err(denied(code))).unwrap().is_none());
    }
    assert_eq!(
        process_directory(&process, uid, |path| fs::metadata(path), |_| Err(denied(libc::EIO)))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EIO),
        "other sweep errors still fail closed"
    );
    fs::remove_dir_all(&root).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_same_user_non_dumpable_process_is_skipped_and_a_readable_process_keeps_its_session() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::fs::MetadataExt as _;
    use std::process::{Command, Stdio};

    struct Child(std::process::Child);

    impl Drop for Child {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                if let Some(mut stdin) = self.0.stdin.take() {
                    let _ = writeln!(stdin, "done");
                }
                let _ = self.0.wait();
            }
        }
    }

    const CHILD: &str = "ANTS_TEST_COPILOT_SESSION_NON_DUMPABLE";
    if std::env::var_os(CHILD).is_some() {
        // SAFETY: PR_SET_DUMPABLE takes one integer argument, after exec so it does not reset.
        assert_eq!(unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) }, 0);
        println!("\nready");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        BufReader::new(std::io::stdin()).read_line(&mut line).unwrap();
        assert_eq!(line, "done\n");
        return;
    }

    let root = ants_test_support::scratch_dir("sweep-session-non-dumpable");
    let hidden = root.join("hidden/files/checkout");
    let visible = root.join("visible/files/checkout");
    fs::create_dir_all(&hidden).unwrap();
    fs::create_dir_all(&visible).unwrap();
    let mut child = Child(Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worktrees::sweep::sessions::tests::a_same_user_non_dumpable_process_is_skipped_and_a_readable_process_keeps_its_session",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .current_dir(&hidden)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap());
    let mut output = BufReader::new(child.0.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(output.read_line(&mut line).unwrap(), 0, "the non-dumpable child exited without being ready");
        if line == "ready\n" {
            break;
        }
    }
    let pid = child.0.id();
    let proc = Path::new("/proc").join(pid.to_string());
    assert_eq!(fs::metadata(&proc).unwrap().uid(), rustix::process::getuid().as_raw());
    let cwd = fs::read_link(proc.join("cwd"));
    if rustix::process::getuid().as_raw() != 0 || cwd.is_err() {
        assert_eq!(cwd.as_ref().unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    }
    let mut ordinary = Child(
        Command::new("sh")
            .args(["-c", "printf 'ready\\n'; read line"])
            .current_dir(&visible)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut ordinary_output = BufReader::new(ordinary.0.stdout.take().unwrap());
    line.clear();
    ordinary_output.read_line(&mut line).unwrap();
    assert_eq!(line, "ready\n");
    let used = using(&root).unwrap();
    assert_eq!(used.contains(&OsString::from("hidden")), cwd.is_ok(), "only an accessible cwd protects a session");
    assert!(used.contains(&OsString::from("visible")));
    writeln!(ordinary.0.stdin.take().unwrap(), "done").unwrap();
    assert!(ordinary.0.wait().unwrap().success());
    writeln!(child.0.stdin.take().unwrap(), "done").unwrap();
    assert!(child.0.wait().unwrap().success());
    assert!(!using(&root).unwrap().contains(&OsString::from("visible")));
    fs::remove_dir_all(&root).unwrap();
}
