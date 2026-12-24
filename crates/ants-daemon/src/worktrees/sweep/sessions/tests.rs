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
