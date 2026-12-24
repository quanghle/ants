//! A git worktree per thread: made, reused, pruned with its branch, started from HEAD or the remote, by ants sharing
//! a repository and by one ant's threads at once, registered by hand or by git, made again when cut short, and whether
//! an ant gets them at all.

use std::process::Command;

use super::repository::Changes;
use super::*;
use crate::test_support::{commit, repo, run};

fn ant() -> UserId {
    "dev-a".parse().unwrap()
}

/// What a [`Worktrees::prune`] did.
#[derive(Debug, Default, PartialEq, Eq)]
struct Pruned {
    removed: usize,
    /// The branches of the removed worktrees kept for the commits they hold.
    kept: Vec<Branch>,
}

impl Worktrees {
    /// Remove the worktree of each thread `expired` tells, whatever it holds, and its branch unless that holds commits
    /// not in the repository's `HEAD`: how the sweep removes, but for the checks that nothing is lost, which
    /// `verify` has its tests for. Then the branches left without a worktree ([`Worktrees::prune_orphans`]).
    async fn prune(&self, mut expired: impl AsyncFnMut(&ThreadId) -> bool) -> Pruned {
        let mut pruned = Pruned::default();
        for thread in &self.threads() {
            let _changing = self.changing.alone().await;
            if !expired(thread).await {
                continue;
            }
            match self.remove(thread).await {
                Ok(kept) => {
                    pruned.removed += 1;
                    pruned.kept.extend(kept);
                }
                Err(e) => panic!("removing {thread}: {e:#}"),
            }
        }
        self.prune_orphans(expired).await;
        pruned
    }

    async fn remove(&self, thread: &ThreadId) -> Result<Option<Branch>> {
        let path = self.path(thread);
        let _alone = self.repository.changes.alone().await;
        self.unlink(thread, &path).await?;
        let counted = self.count(thread).await?;
        let kept = Some(counted).filter(|b| b.commits > 0);
        if kept.is_none() {
            self.delete_branch_at(&self.branch(thread), None).await?;
        }
        Ok(kept)
    }
}

fn thread(name: &str) -> ThreadId {
    name.parse().unwrap()
}

#[tokio::test]
async fn each_thread_gets_its_own_worktree_and_keeps_it() {
    let Some(repo) = repo("worktrees-own") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo.join("sub"), &home).await.unwrap();
    let a = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    let b = worktrees.checkout(&thread("b")).await.unwrap().cwd;
    assert_eq!((a.clone(), b.clone()), (home.join("worktrees/a/sub"), home.join("worktrees/b/sub")));
    assert_eq!(std::fs::read_to_string(a.join("file")).unwrap(), "one");
    assert_eq!(run(&a, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    std::fs::write(a.join("file"), "edited").unwrap();
    assert_eq!(worktrees.checkout(&thread("a")).await.unwrap().cwd, a);
    assert_eq!(std::fs::read_to_string(a.join("file")).unwrap(), "edited", "the worktree is reused");
    assert_eq!(std::fs::read_to_string(b.join("file")).unwrap(), "one");
    assert_eq!(std::fs::read_to_string(repo.join("sub/file")).unwrap(), "one");
    assert_eq!(worktrees.threads(), [thread("a"), thread("b")]);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn expired_threads_lose_their_worktree_and_merged_branch() {
    let Some(repo) = repo("worktrees-prune") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let (a, b, c) = (thread("a"), thread("b"), thread("c"));
    for t in [&a, &b, &c] {
        worktrees.checkout(t).await.unwrap();
    }
    std::fs::write(home.join("worktrees/a/sub/file"), "uncommitted").unwrap();
    commit(&home.join("worktrees/b"), "work of b");
    let ahead = Branch { thread: b.clone(), name: "ants/dev-a/b".to_owned(), commits: 1, upstream: None };
    assert_eq!(worktrees.ahead(&b).await, Some(ahead.clone()));
    assert_eq!(worktrees.ahead(&a).await, None, "uncommitted work is no commit");
    assert_eq!(worktrees.ahead(&thread("d")).await, None, "no branch");
    let pruned = worktrees.prune(async |t: &ThreadId| *t != c).await;
    assert_eq!(pruned, Pruned { removed: 2, kept: vec![ahead] });
    assert_eq!(worktrees.threads(), std::slice::from_ref(&c));
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.lines().collect::<Vec<_>>(), ["ants/dev-a/b", "ants/dev-a/c"], "unmerged work is kept");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 2);
    let again = worktrees.checkout(&b).await.unwrap().cwd;
    assert_eq!(run(&again, &["log", "-1", "--format=%s"]).trim(), "work of b", "a kept branch is checked out again");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn worktrees_left_behind_are_found_from_their_repository() {
    let Some(repo) = repo("worktrees-left") else { return };
    let home = repo.parent().unwrap().join("home");
    assert!(Worktrees::left_behind(&ant(), &home).await.is_none(), "no worktrees");
    let worktrees = Worktrees::find(&ant(), &repo.join("sub"), &home).await.unwrap();
    let (a, b) = (thread("a"), thread("b"));
    worktrees.checkout(&a).await.unwrap();
    worktrees.checkout(&b).await.unwrap();
    // Not a worktree: skipped when looking for the repository, and never mistaken for a thread of the enclosing one.
    std::fs::remove_file(home.join("worktrees/a/.git")).unwrap();
    let moved = repo.parent().unwrap().join("moved");
    std::fs::rename(&repo, &moved).unwrap();
    run(&moved, &["worktree", "repair", home.join("worktrees/b").to_str().unwrap()]);
    let left = Worktrees::left_behind(&ant(), &home).await.unwrap();
    assert_eq!(left.prune(async |_: &ThreadId| true).await, Pruned { removed: 2, kept: Vec::new() });
    assert!(left.threads().is_empty());
    assert_eq!(run(&moved, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 1);
    let branches = run(&moved, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches, "", "merged branches are deleted");
    std::fs::remove_dir_all(moved.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_missing_or_broken_worktree_is_created_again() {
    let Some(repo) = repo("worktrees-broken") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let a = thread("a");
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    std::fs::remove_dir_all(&path).unwrap();
    assert_eq!(worktrees.checkout(&a).await.unwrap().cwd, path, "a registered worktree whose directory is gone");
    std::fs::remove_file(path.join(".git")).unwrap();
    assert_eq!(worktrees.checkout(&a).await.unwrap().cwd, path, "a directory that is no worktree");
    assert_eq!(std::fs::read_to_string(path.join("sub/file")).unwrap(), "one");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn ants_sharing_a_repository_check_out_and_prune_at_once() {
    let Some(repo) = repo("worktrees-shared-repo") else { return };
    let root = repo.parent().unwrap();
    let mut all = Vec::new();
    for i in 0..24 {
        let ant: UserId = format!("dev-{i}").parse().unwrap();
        let workdir = if i % 2 == 0 { repo.clone() } else { repo.join("sub") };
        all.push(Worktrees::find(&ant, &workdir, &root.join(format!("home-{i}"))).await.unwrap());
    }
    let threads: Vec<ThreadId> = (0..3).map(|j| thread(&format!("t{j}"))).collect();
    let checkouts = all.iter().flat_map(|w| threads.iter().map(move |t| w.checkout(t)));
    for dir in futures::future::join_all(checkouts).await {
        let dir = dir.unwrap().cwd;
        assert!(dir.join("file").is_file() || dir.join("sub/file").is_file(), "{}", dir.display());
    }
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.lines().count(), 72);
    let pruned = futures::future::join_all(all.iter().map(|w| w.prune(async |_: &ThreadId| true))).await;
    assert!(pruned.iter().all(|p| *p == Pruned { removed: 3, kept: Vec::new() }), "{pruned:?}");
    assert_eq!(run(&repo, &["branch", "--list", "ants/*"]), "");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 1);
    assert!(!repo.join(".git/worktrees").exists(), "removed once it holds no registration, as git does");
    std::fs::remove_dir_all(root).unwrap();
}

/// Make `script` the `post-checkout` hook of `repo`, which git runs at the end of each `git worktree add`.
fn hook(repo: &Path, script: &str) {
    let hook = repo.join(".git/hooks/post-checkout");
    std::fs::write(&hook, format!("#!/bin/sh\n{script}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

#[tokio::test]
async fn a_failed_checkout_leaves_no_branch() {
    let Some(repo) = repo("worktrees-failed") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let unrelated = thread("unrelated");
    let unrelated_path = worktrees.checkout(&unrelated).await.unwrap().cwd;
    std::fs::write(unrelated_path.join("keep"), "unrelated").unwrap();
    hook(&repo, "exit 1");
    assert!(worktrees.checkout(&thread("a")).await.is_err());
    assert_eq!(
        run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]).trim(),
        "ants/dev-a/unrelated",
        "only the unrelated branch stays"
    );
    assert!(!home.join("worktrees/a").exists());
    assert_eq!(std::fs::read_to_string(unrelated_path.join("keep")).unwrap(), "unrelated");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
fn commit_on_failed_checkout(repo: &Path, branch: &str, after_retry: bool) -> PathBuf {
    let marker = repo.parent().unwrap().join("first");
    let commit = repo.parent().unwrap().join("external-commit");
    let git_dir = repo.join(".git");
    let advance = format!(
        "new=$(git --git-dir='{}' -c user.name=t -c user.email=t@t commit-tree 'HEAD^{{tree}}' -p HEAD -m external) && \
         git --git-dir='{}' update-ref -m external 'refs/heads/{branch}' \"$new\" && echo \"$new\" > '{}'",
        git_dir.display(),
        git_dir.display(),
        commit.display()
    );
    let script = if after_retry {
        format!("if [ -f '{}' ]; then {advance}; else touch '{}'; fi; exit 1", marker.display(), marker.display())
    } else {
        format!("if [ ! -f '{}' ]; then touch '{}'; {advance}; fi; exit 1", marker.display(), marker.display())
    };
    hook(repo, &script);
    commit
}

#[cfg(unix)]
#[tokio::test]
async fn failed_add_keeps_a_commit_added_after_retry_observed_the_branch() {
    for by_hand in [true, false] {
        let Some(repo) = repo(&format!("worktrees-failed-retry-advance-{by_hand}")) else { return };
        let root = repo.parent().unwrap();
        let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
        let worktrees = Worktrees { by_hand, ..worktrees };
        let thread = thread("a");
        let branch = worktrees.branch(&thread);
        let commit = commit_on_failed_checkout(&repo, &branch, true);
        assert!(worktrees.checkout(&thread).await.is_err());
        let external = std::fs::read_to_string(&commit).unwrap();
        assert!(worktrees.owns_branch(&branch).await.unwrap(), "the add still owns the branch");
        assert_eq!(run(&repo, &["rev-parse", &branch]).trim(), external.trim());
        assert_eq!(run(&repo, &["show", "-s", "--format=%s", &branch]).trim(), "external");
        assert!(!worktrees.path(&thread).exists(), "only the failed checkout goes");
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn failed_add_keeps_a_commit_added_after_the_first_add_created_the_branch() {
    for by_hand in [true, false] {
        let Some(repo) = repo(&format!("worktrees-failed-first-advance-{by_hand}")) else { return };
        let root = repo.parent().unwrap();
        let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
        let worktrees = Worktrees { by_hand, ..worktrees };
        let thread = thread("a");
        let branch = worktrees.branch(&thread);
        let commit = commit_on_failed_checkout(&repo, &branch, false);
        assert!(worktrees.checkout(&thread).await.is_err());
        let external = std::fs::read_to_string(&commit).unwrap();
        assert!(worktrees.owns_branch(&branch).await.unwrap(), "the add still owns the branch");
        assert_eq!(run(&repo, &["rev-parse", &branch]).trim(), external.trim());
        assert_eq!(run(&repo, &["show", "-s", "--format=%s", &branch]).trim(), "external");
        assert!(!worktrees.path(&thread).exists(), "only the failed checkout goes");
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn failed_add_deletes_the_branch_created_on_retry_after_head_moves() {
    for by_hand in [true, false] {
        let Some(repo) = repo(&format!("worktrees-failed-retry-new-head-{by_hand}")) else { return };
        let root = repo.parent().unwrap();
        let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
        let worktrees = Worktrees { by_hand, ..worktrees };
        let thread = thread("a");
        let branch = worktrees.branch(&thread);
        let initial = run(&repo, &["rev-parse", "HEAD"]);
        let marker = root.join("refused");
        let retry_tip = root.join("retry-tip");
        reference_hook(
            &repo,
            &format!(
                "if [ \"$1\" = prepared ]; then\n\
                 while read -r old new ref; do\n\
                 if [ \"$ref\" = 'refs/heads/{branch}' ] && [ ! -f '{}' ]; then\n\
                 touch '{}' || exit 1\n\
                 git -C '{}' -c user.name=t -c user.email=t@t commit --quiet --allow-empty -m moved || exit 1\n\
                 exit 1\n\
                 fi\n\
                 done\n\
                 fi",
                marker.display(),
                marker.display(),
                repo.display()
            ),
        );
        hook(
            &repo,
            &format!(
                "git -C '{}' rev-parse 'refs/heads/{branch}' > '{}' || exit 1\nexit 1",
                repo.display(),
                retry_tip.display()
            ),
        );
        let error = worktrees.add_on(&thread, &worktrees.path(&thread), &branch, Some("HEAD")).await.unwrap_err();
        assert!(marker.is_file(), "{error:#}");
        assert!(retry_tip.is_file(), "the retry reached the failing checkout hook: {error:#}");
        let moved = run(&repo, &["rev-parse", "HEAD"]);
        assert_ne!(moved, initial);
        assert_eq!(run(&repo, &["show", "-s", "--format=%s", "HEAD"]).trim(), "moved");
        assert_eq!(std::fs::read_to_string(&retry_tip).unwrap(), moved, "the retry created the branch at the new HEAD");
        assert!(!worktrees.has_branch(&branch).await, "the unchanged branch created by the failed retry goes");
        assert!(
            run(&repo, &["for-each-ref", "--format=%(refname)", "refs/ants-worktree-ownership/dev-a/a"]).is_empty(),
            "its ownership ref goes too"
        );
        assert!(!worktrees.path(&thread).exists(), "the failed checkout goes");
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn failed_add_keeps_a_commit_added_after_ownership_was_observed() {
    let Some(repo) = repo("worktrees-failed-ownership-advance") else { return };
    let root = repo.parent().unwrap();
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let thread = thread("a");
    let branch = worktrees.branch(&thread);
    let mut observed = None;
    worktrees.create_owned_branch(&branch, "HEAD", &mut observed).await.unwrap();
    let initial = observed.unwrap();
    assert!(worktrees.owns_branch(&branch).await.unwrap());
    assert_eq!(worktrees.branch_ref_tip(&branch).await.unwrap().as_deref(), Some(initial.as_str()));
    let tree = run(&repo, &["rev-parse", "HEAD^{tree}"]);
    let external = run(
        &repo,
        &["-c", "user.name=t", "-c", "user.email=t@t", "commit-tree", tree.trim(), "-p", &initial, "-m", "external"],
    );
    let external = external.trim();
    run(&repo, &["update-ref", "-m", "external", &format!("refs/heads/{branch}"), external]);
    let ownership = "refs/ants-worktree-ownership/dev-a/a";
    assert!(worktrees.delete_failed_branch(&worktrees.path(&thread), &branch, &initial).await.is_err());
    assert_eq!(run(&repo, &["rev-parse", &branch]).trim(), external);
    assert_eq!(run(&repo, &["rev-parse", ownership]).trim(), initial, "the ref transaction leaves ownership too");
    assert_eq!(run(&repo, &["show", "-s", "--format=%s", &branch]).trim(), "external");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn failed_add_keeps_a_hand_created_branch_even_with_a_private_ownership_ref() {
    let Some(repo) = repo("worktrees-failed-hand-created") else { return };
    let root = repo.parent().unwrap();
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let thread = thread("a");
    let branch = worktrees.branch(&thread);
    let initial = run(&repo, &["rev-parse", "HEAD"]);
    run(&repo, &["update-ref", "refs/ants-worktree-ownership/dev-a/a", initial.trim()]);
    run(&repo, &["branch", &branch]);
    assert!(!worktrees.owns_branch(&branch).await.unwrap(), "the hand-created reflog does not prove ownership");
    hook(&repo, "exit 1");
    assert!(worktrees.add_on(&thread, &worktrees.path(&thread), &branch, Some("HEAD")).await.is_err());
    assert_eq!(run(&repo, &["rev-parse", &branch]), initial);
    assert_eq!(run(&repo, &["rev-parse", "refs/ants-worktree-ownership/dev-a/a"]), initial);
    assert!(!worktrees.path(&thread).exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn a_failed_add_keeps_a_branch_checked_out_in_another_worktree() {
    let Some(repo) = repo("worktrees-failed-linked") else { return };
    let root = repo.parent().unwrap();
    let home = root.join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let owner = thread("b");
    let owned = worktrees.checkout(&owner).await.unwrap().cwd;
    let branch = worktrees.branch(&owner);
    let tip = run(&repo, &["rev-parse", &branch]);
    let external = root.join("external");
    run(&repo, &["worktree", "add", "--quiet", "--force", external.to_str().unwrap(), &branch]);
    std::fs::write(external.join("unsaved"), "external work").unwrap();
    run(&repo, &["worktree", "remove", "--force", owned.to_str().unwrap()]);
    assert!(worktrees.owns_branch(&branch).await.unwrap());

    let failing = thread("a");
    let path = worktrees.path(&failing);
    let error = worktrees.add_on(&failing, &path, &branch, Some("HEAD")).await.unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("already used") || message.contains("already checked out"), "{message}");
    assert!(!path.exists(), "the failed checkout is cleaned");
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    assert!(!listed.contains(path.to_str().unwrap()), "{listed}");
    assert_eq!(run(&repo, &["rev-parse", &format!("refs/heads/{branch}")]), tip);
    assert_eq!(run(&external, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{branch}"));
    assert_eq!(run(&external, &["rev-parse", "HEAD"]), tip);
    assert_eq!(std::fs::read_to_string(external.join("unsaved")).unwrap(), "external work");

    hook(&repo, "exit 1");
    let unclaimed = thread("c");
    assert!(worktrees.checkout(&unclaimed).await.is_err());
    assert!(!worktrees.path(&unclaimed).exists());
    assert!(!worktrees.has_branch(&worktrees.branch(&unclaimed)).await, "an unclaimed failed add's branch goes");
    assert_eq!(run(&external, &["rev-parse", "HEAD"]), tip);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn failed_add_cleanup_keeps_its_own_branch_checked_out_in_another_worktree() {
    let Some(repo) = repo("worktrees-failed-add-linked") else { return };
    let root = repo.parent().unwrap();
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let a = thread("a");
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    let branch = worktrees.branch(&a);
    std::fs::remove_dir_all(&path).unwrap();
    run(&repo, &["worktree", "prune"]);
    let other = root.join("other");
    run(&repo, &["worktree", "add", "--quiet", other.to_str().unwrap(), &branch]);
    std::fs::write(other.join("unsaved"), "external work").unwrap();
    let tip = run(&other, &["rev-parse", "HEAD"]);
    let error = worktrees.add_on(&a, &path, &branch, Some("HEAD")).await.unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("already used") || message.contains("already checked out"), "{message}");
    assert!(!path.exists());
    assert!(worktrees.owns_branch(&branch).await.unwrap());
    assert_eq!(run(&repo, &["rev-parse", &branch]), tip);
    assert_eq!(run(&other, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{branch}"));
    assert_eq!(run(&other, &["rev-parse", "HEAD"]), tip);
    assert_eq!(std::fs::read_to_string(other.join("unsaved")).unwrap(), "external work");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn failed_native_checkout_removes_only_its_partial_files_and_registration() {
    let Some(repo) = repo("worktrees-native-failed") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let keep = thread("keep");
    let kept = worktrees.checkout(&keep).await.unwrap().cwd;
    std::fs::write(kept.join("keep"), "unrelated work").unwrap();
    let orphan = thread("orphan");
    let orphan_path = worktrees.checkout(&orphan).await.unwrap().cwd;
    std::fs::remove_dir_all(&orphan_path).unwrap();
    let failing = thread("failing");
    let branch = worktrees.branch(&failing);
    run(&repo, &["branch", &branch]);
    let path = home.join("worktrees/failing");
    hook(&repo, "mkdir -p partial; echo checkout > partial/file; echo 'No space left on device' >&2; exit 1");
    let native = Worktrees { by_hand: false, ..worktrees };
    let error = native.checkout(&failing).await.unwrap_err();
    assert!(error.to_string().contains("No space left on device"), "{error:#}");
    assert!(!path.exists(), "even Git's partial checkout is gone");
    assert!(native.has_branch(&branch).await, "an existing branch is never deleted");
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    assert!(!listed.contains(path.to_str().unwrap()), "{listed}");
    assert!(listed.contains(kept.to_str().unwrap()), "{listed}");
    assert!(listed.contains(orphan_path.to_str().unwrap()), "an unrelated prunable registration stays: {listed}");
    assert_eq!(std::fs::read_to_string(kept.join("keep")).unwrap(), "unrelated work");
    std::fs::remove_file(repo.join(".git/hooks/post-checkout")).unwrap();
    assert!(native.checkout(&failing).await.unwrap().cwd.join(".git").is_file());
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn failed_marker_inspection_never_clears_existing_work_or_registration() {
    let Some(repo) = repo("worktrees-marker-inspection") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let thread = thread("keep");
    let path = worktrees.checkout(&thread).await.unwrap().cwd;
    std::fs::write(path.join("unsaved"), "unsaved work").unwrap();
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    let marker = path.join(".git");
    std::fs::rename(&marker, path.join("saved-git")).unwrap();
    std::os::unix::fs::symlink(".git", &marker).unwrap();
    let error = worktrees.checkout(&thread).await.unwrap_err();
    let expected = std::fs::metadata(&marker).unwrap_err();
    assert_eq!(error.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), expected.raw_os_error());
    assert!(error.to_string().contains(marker.to_str().unwrap()), "{error:#}");
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "registration survives an I/O error");
    let branch = worktrees.branch(&thread);
    let error = worktrees.add_on(&thread, &path, &branch, None).await.unwrap_err();
    assert!(error.is::<CheckoutInspection>(), "{error:#}");
    assert_eq!(error.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), expected.raw_os_error());
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "the add must not clear a failed inspection");

    std::fs::remove_file(&marker).unwrap();
    std::os::unix::fs::symlink("missing", &marker).unwrap();
    let error = worktrees.checkout(&thread).await.unwrap_err();
    let expected = std::fs::metadata(&marker).unwrap_err();
    assert_eq!(error.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), expected.raw_os_error());
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "a dangling marker is not absence");
    let error = worktrees.add_on(&thread, &path, &branch, None).await.unwrap_err();
    assert!(error.is::<CheckoutInspection>(), "{error:#}");
    assert_eq!(error.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), expected.raw_os_error());
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "the add must not clear a dangling marker");

    std::fs::remove_file(&marker).unwrap();
    std::fs::create_dir(&marker).unwrap();
    let error = worktrees.checkout(&thread).await.unwrap_err();
    assert!(error.to_string().contains("not a regular git worktree marker"), "{error:#}");
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "registration survives an unexpected marker");
    let error = worktrees.add_on(&thread, &path, &branch, Some("HEAD")).await.unwrap_err();
    assert!(error.is::<CheckoutInspection>(), "{error:#}");
    assert!(format!("{error:#}").contains("not a regular git worktree marker"), "{error:#}");
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "the add must not clear an unexpected marker");

    std::fs::remove_dir(&marker).unwrap();
    std::fs::rename(path.join("saved-git"), &marker).unwrap();
    assert_eq!(worktrees.checkout(&thread).await.unwrap().cwd, path);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn retry_marker_inspection_never_clears_existing_work_or_registration() {
    let Some(repo) = repo("worktrees-retry-marker-inspection") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let thread = thread("keep");
    let path = worktrees.checkout(&thread).await.unwrap().cwd;
    std::fs::write(path.join("unsaved"), "unsaved work").unwrap();
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    let marker = path.join(".git");
    let branch = worktrees.branch(&thread);
    worktrees.retry_add(&path, &branch, "HEAD", None, &mut None).await.unwrap();
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "a valid checkout is never cleared on retry");
    let stale = CheckoutIdentity::of(&path).unwrap().unwrap();
    std::fs::copy(&marker, path.join("replacement-git")).unwrap();
    std::fs::remove_file(&marker).unwrap();
    std::fs::rename(path.join("replacement-git"), &marker).unwrap();
    worktrees.retry_add(&path, &branch, "HEAD", Some(&stale), &mut None).await.unwrap();
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(
        run(&repo, &["worktree", "list", "--porcelain"]),
        listed,
        "a changed checkout marker is never cleared on retry"
    );
    std::fs::rename(&marker, path.join("saved-git")).unwrap();
    std::os::unix::fs::symlink(".git", &marker).unwrap();
    let error = worktrees.retry_add(&path, &branch, "HEAD", None, &mut None).await.unwrap_err();
    assert!(error.is::<CheckoutInspection>(), "{error:#}");
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "unsaved work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed);
    std::fs::remove_file(&marker).unwrap();
    std::fs::rename(path.join("saved-git"), &marker).unwrap();
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn retry_preserves_a_replacement_directory_without_a_worktree_marker() {
    let Some(repo) = repo("worktrees-retry-replaced-directory") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let thread = thread("replaced");
    let path = worktrees.checkout(&thread).await.unwrap().cwd;
    let stale = CheckoutIdentity::of(&path).unwrap().unwrap();
    let moved = path.with_file_name("moved");
    std::fs::rename(&path, &moved).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("unsaved"), "foreign work").unwrap();
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    let branch = worktrees.branch(&thread);
    let error = worktrees.retry_add(&path, &branch, "HEAD", Some(&stale), &mut None).await.unwrap_err();
    assert!(format!("{error:#}").contains("has no git worktree marker"), "{error:#}");
    assert_eq!(std::fs::read_to_string(path.join("unsaved")).unwrap(), "foreign work");
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed);
    assert!(moved.join(".git").is_file());
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[test]
fn worktree_host_errors_are_distinct_from_git_conflicts() {
    for (text, host) in [
        ("fatal: unable to write: No space left on device", HostFailure::Storage),
        ("ENOSPC: no space left on device", HostFailure::Storage),
        ("Disk quota exceeded", HostFailure::Storage),
        ("fatal: could not create work tree dir: Permission denied", HostFailure::Permission),
        ("fatal: Read-only file system", HostFailure::ReadOnly),
        ("Too many open files", HostFailure::Resources),
        ("fatal: Input/output error", HostFailure::Io),
    ] {
        assert_eq!(HostFailure::of(&anyhow::anyhow!(text)), Some(host), "{text}");
    }
    assert_eq!(
        HostFailure::of(&anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::StorageFull))),
        Some(HostFailure::Storage)
    );
    assert_eq!(
        HostFailure::of(&anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ReadOnlyFilesystem))),
        Some(HostFailure::ReadOnly)
    );
    assert_eq!(
        HostFailure::of(&anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::OutOfMemory))),
        Some(HostFailure::Resources)
    );
    for text in [
        "branch is already checked out",
        "cannot lock ref",
        "post-checkout hook failed",
        "invalid reference",
        "path /weio/fails",
    ] {
        assert_eq!(HostFailure::of(&anyhow::anyhow!(text)), None, "{text}");
    }
}

#[tokio::test]
async fn a_ref_lock_held_before_checkout_is_never_forgotten_even_when_stale() {
    let Some(repo) = repo("worktrees-stale-ref-lock") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    if !worktrees.common.join("refs/heads").is_dir() {
        return;
    }
    let own = thread("own");
    let other = thread("other");
    let lock = |branch: &str| {
        let lock = worktrees.common.join(format!("refs/heads/{branch}.lock"));
        std::fs::create_dir_all(lock.parent().unwrap()).unwrap();
        std::fs::write(&lock, "held").unwrap();
        lock
    };
    let stale = |lock: &std::path::Path| {
        let file = std::fs::File::options().write(true).open(lock).unwrap();
        let at = std::time::SystemTime::now() - ADD_TIMEOUT - std::time::Duration::from_secs(10);
        file.set_times(std::fs::FileTimes::new().set_modified(at)).unwrap();
    };
    let other_lock = lock(&worktrees.branch(&other));
    stale(&other_lock);
    let own_lock = lock(&worktrees.branch(&own));
    let e = worktrees.checkout(&own).await.unwrap_err();
    let error = format!("{e:#}");
    assert!(error.contains("cannot lock ref") || error.contains("File exists"), "{error}");
    assert_eq!(std::fs::read_to_string(&own_lock).unwrap(), "held", "a fresh lock belongs to another Git");
    stale(&own_lock);
    let e = worktrees.checkout(&own).await.unwrap_err();
    let error = format!("{e:#}");
    assert!(error.contains("cannot lock ref") || error.contains("File exists"), "{error}");
    assert_eq!(std::fs::read_to_string(&own_lock).unwrap(), "held", "age does not establish ownership");
    std::fs::remove_file(&own_lock).unwrap();
    let path = worktrees.checkout(&own).await.unwrap().cwd;
    assert!(path.join(".git").is_file());
    assert!(other_lock.exists(), "another thread's stale lock stays untouched");
    std::fs::write(&own_lock, "held again").unwrap();
    stale(&own_lock);
    assert_eq!(worktrees.checkout(&own).await.unwrap().cwd, path, "an existing worktree is reused");
    assert!(own_lock.exists(), "an existing branch is never cleared");
    {
        let _alone = worktrees.repository.changes.alone().await;
        worktrees.unlink(&own, &path).await.unwrap();
    }
    let alternate = home.join("worktrees/alternate");
    let e = worktrees.add_on(&own, &alternate, &worktrees.branch(&own), Some("HEAD")).await.unwrap_err();
    let error = format!("{e:#}");
    assert!(
        error.contains("already exists") || error.contains("cannot lock ref") || error.contains("File exists"),
        "{error}"
    );
    assert!(worktrees.has_branch(&worktrees.branch(&own)).await);
    assert_eq!(std::fs::read_to_string(&own_lock).unwrap(), "held again");
    assert!(!alternate.exists(), "the existing branch's retry did not reuse an early checkout return");
    assert!(
        worktrees.add_on(&own, &alternate, &worktrees.branch(&other), Some("HEAD")).await.is_err(),
        "the other thread's stale lock remains a Git failure"
    );
    assert!(other_lock.exists(), "even a checkout requested by another thread cannot clear it");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
fn reference_hook(repo: &Path, script: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    let hook = repo.join(".git/hooks/reference-transaction");
    std::fs::write(&hook, format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
async fn appears(path: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_live_external_git_keeps_its_old_ref_lock_until_it_finishes() {
    let Some(repo) = repo("worktrees-live-ref-lock") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    if !worktrees.by_hand {
        return;
    }
    let own = thread("own");
    let branch = worktrees.branch(&own);
    let lock = worktrees.common.join(format!("refs/heads/{branch}.lock"));
    let marker = repo.parent().unwrap().join("held");
    let release = repo.parent().unwrap().join("release");
    reference_hook(
        &repo,
        &format!(
            "if [ \"$1\" = prepared ] && [ ! -f '{}' ]; then\n touch '{}'\n i=0; while [ ! -f '{}' ] && [ \"$i\" -lt 100 ]; do sleep 0.05; i=$((i+1)); done\nfi",
            marker.display(),
            marker.display(),
            release.display()
        ),
    );
    let mut external = tokio::process::Command::new("git")
        .args(["update-ref", &format!("refs/heads/{branch}"), "HEAD"])
        .current_dir(&repo)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    appears(&marker).await;
    assert!(lock.is_file());
    let file = std::fs::File::options().write(true).open(&lock).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::now() - ADD_TIMEOUT)).unwrap();
    drop(file);
    let e = worktrees.checkout(&own).await;
    assert!(e.is_err(), "another Git must keep checkout from acquiring its ref");
    let error = format!("{:#}", e.unwrap_err());
    assert!(error.contains("cannot lock ref") || error.contains("File exists"), "{error}");
    assert!(lock.is_file(), "another live Git still owns the lock even after two minutes");
    assert!(external.try_wait().unwrap().is_none());
    std::fs::write(&release, "").unwrap();
    assert!(external.wait().await.unwrap().success(), "removing the lock would break Git's live transaction");
    assert!(!lock.exists());
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_timed_out_checkout_leaves_its_ref_lock_for_the_owner_to_release() {
    let Some(repo) = repo("worktrees-own-timed-out-ref-lock") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    if !worktrees.by_hand {
        return;
    }
    let own = thread("own");
    let branch = worktrees.branch(&own);
    let lock = worktrees.common.join(format!("refs/heads/{branch}.lock"));
    let marker = repo.parent().unwrap().join("held");
    reference_hook(
        &repo,
        &format!(
            "if [ \"$1\" = prepared ] && [ ! -f '{}' ]; then\n touch '{}'\n sleep 3\nfi",
            marker.display(),
            marker.display()
        ),
    );
    let hurried = Worktrees { add_timeout: Duration::from_secs(1), ..worktrees };
    let e = hurried.checkout(&own).await.unwrap_err();
    let error = format!("{e:#}");
    assert!(error.contains("cannot lock ref") || error.contains("File exists"), "{error}");
    assert!(marker.is_file(), "the checkout's own Git held the ref lock in its hook");
    assert!(lock.is_file(), "a timeout alone does not prove which process owns the lock");
    assert!(!hurried.has_branch(&branch).await);
    std::fs::remove_file(&lock).unwrap();
    let path = hurried.checkout(&own).await.unwrap().cwd;
    assert!(path.join(".git").is_file(), "the next delivery works once the owner releases the lock");
    assert!(!lock.exists());
    assert!(hurried.has_branch(&branch).await);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn an_external_git_acquiring_the_ref_after_add_is_queued_keeps_it_through_our_timeouts() {
    use std::os::unix::fs::MetadataExt as _;
    let Some(repo) = repo("worktrees-external-after-add-queued") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    if !worktrees.by_hand {
        return;
    }
    let own = thread("own");
    let branch = worktrees.branch(&own);
    let lock = worktrees.common.join(format!("refs/heads/{branch}.lock"));
    assert!(!lock.exists(), "the ref lock starts absent");
    run(&repo, &["config", "core.filesRefLockTimeout", "10000"]);
    let marker = repo.parent().unwrap().join("held");
    let release = repo.parent().unwrap().join("release");
    let log = repo.parent().unwrap().join("checkout.log");
    let subscriber =
        tracing_subscriber::fmt().with_writer(Arc::new(std::fs::File::create(&log).unwrap())).without_time().finish();
    let _logs = ants_test_support::capture_logs(subscriber);
    reference_hook(
        &repo,
        &format!(
            "if [ \"$1\" = prepared ] && [ ! -f '{}' ]; then\n touch '{}'\n i=0; while [ ! -f '{}' ] && [ \"$i\" -lt 100 ]; do sleep 0.05; i=$((i+1)); done\nfi",
            marker.display(),
            marker.display(),
            release.display()
        ),
    );
    let hurried = Worktrees { add_timeout: Duration::from_secs(1), ..worktrees };
    let gate = hurried.repository.changes.alone().await.unwrap();
    let path = hurried.path(&own);
    let mut adding = std::pin::pin!(hurried.add_on(&own, &path, &branch, Some("HEAD")));
    assert!(futures::poll!(&mut adding).is_pending(), "the first add is queued after observing the absent lock");
    let mut external = tokio::process::Command::new("git")
        .args(["update-ref", &format!("refs/heads/{branch}"), "HEAD"])
        .current_dir(&repo)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    appears(&marker).await;
    let inode = std::fs::metadata(&lock).unwrap().ino();
    drop(gate);
    let e = adding.await;
    assert!(e.is_err(), "our queued checkout must time out; an external Git must keep it from acquiring its ref");
    let error = format!("{:#}", e.unwrap_err());
    assert!(error.contains("no answer within"), "Git must time out before reporting lock contention: {error}");
    assert!(!error.contains("cannot lock ref") && !error.contains("File exists"), "{error}");
    assert!(!hurried.has_branch(&branch).await, "the external transaction has not committed");
    assert_eq!(std::fs::metadata(&lock).unwrap().ino(), inode, "a queued external Git owns this same lock");
    assert!(external.try_wait().unwrap().is_none(), "the external Git is still holding the ref");
    assert!(
        std::fs::read_to_string(&log).unwrap().contains("leaving a git ref lock after checkout failed"),
        "the daemon warns when a ref lock is left in place"
    );
    std::fs::write(&release, "").unwrap();
    assert!(external.wait().await.unwrap().success(), "our checkout must not break the live external transaction");
    assert!(!lock.exists());
    assert!(hurried.has_branch(&branch).await);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn an_add_git_does_not_end_in_time_fails_and_leaves_nothing() {
    let Some(repo) = repo("worktrees-slow") else { return };
    let home = repo.parent().unwrap().join("home");
    hook(&repo, "sleep 30");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let hurried = Worktrees { add_timeout: Duration::from_secs(2), ..worktrees };
    let e = hurried.checkout(&thread("a")).await.unwrap_err();
    assert!(format!("{e:#}").contains("no answer within 2s"), "{e:#}");
    assert_eq!(run(&repo, &["branch", "--list", "ants/*"]), "", "the branch the add made is gone");
    assert!(!home.join("worktrees/a").exists());
    std::fs::remove_file(repo.join(".git/hooks/post-checkout")).unwrap();
    let worktrees = Worktrees { add_timeout: ADD_TIMEOUT, ..hurried };
    assert_eq!(worktrees.checkout(&thread("a")).await.unwrap().cwd, home.join("worktrees/a"), "tried again later");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn adds_run_beside_each_other_and_any_other_change_alone() {
    use futures::FutureExt as _;
    let changes = Changes::default();
    let adding = futures::future::join_all((0..ADDS_AT_ONCE).map(|_| changes.adding())).await;
    assert!(changes.adding().now_or_never().is_none(), "no more adds at once");
    let mut alone = std::pin::pin!(changes.alone());
    assert!(futures::poll!(&mut alone).is_pending(), "not beside an add");
    drop(adding);
    assert!(changes.adding().now_or_never().is_none(), "an add asked for later waits for the change");
    let held = alone.await;
    assert!(changes.adding().now_or_never().is_none() && changes.alone().now_or_never().is_none());
    drop(held);
    assert!(changes.adding().now_or_never().is_some());
}

#[tokio::test]
async fn ants_of_one_repository_share_its_changes() {
    let Some(repo) = repo("worktrees-one-repository") else { return };
    let root = repo.parent().unwrap();
    let a = Worktrees::find(&ant(), &repo, &root.join("home-a")).await.unwrap();
    let b = Worktrees::find(&"dev-b".parse().unwrap(), &repo.join("sub"), &root.join("home-b")).await.unwrap();
    assert!(Arc::ptr_eq(&a.repository, &b.repository));
    let _alone = a.repository.changes.alone().await;
    let waiting = tokio::time::timeout(Duration::from_millis(300), b.checkout(&thread("t"))).await;
    assert!(waiting.is_err(), "no add beside another ant's removal");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn new_threads_of_one_ant_get_their_worktrees_at_once_but_no_removal_beside() {
    use futures::FutureExt as _;
    let Some(repo) = repo("worktrees-one-ant-at-once") else { return };
    let root = repo.parent().unwrap();
    let (started, seen, release) = (root.join("started"), root.join("seen"), root.join("release"));
    std::fs::create_dir(&started).unwrap();
    std::fs::create_dir(&seen).unwrap();
    // Each add waits up to 10s for the other to start, notes how many started, then holds its setup until the test
    // has tried a removal (30s at most): one after the other, the first would see itself alone.
    hook(
        &repo,
        &format!(
            "cd '{}' && touch $$ && i=0; while [ $(ls | wc -l) -lt 2 ] && [ $i -lt 100 ]; do sleep 0.1; \
             i=$((i+1)); done; n=$(ls | wc -l | tr -d ' '); i=0; while [ ! -e '{}' ] && [ $i -lt 300 ]; do \
             sleep 0.1; i=$((i+1)); done; echo $n > '{}/'$$",
            started.display(),
            release.display(),
            seen.display()
        ),
    );
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let (a, b) = (thread("a"), thread("b"));
    let checkouts = futures::future::join(worktrees.checkout(&a), worktrees.checkout(&b));
    let removal = async {
        let both = async {
            while std::fs::read_dir(&started).unwrap().count() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(15), both).await;
        let waited = worktrees.changing.alone().now_or_never().is_none();
        std::fs::write(&release, "").unwrap();
        waited
    };
    let ((a, b), waited) = futures::future::join(checkouts, removal).await;
    a.unwrap();
    b.unwrap();
    assert!(waited, "no removal beside a thread's setup");
    let seen: Vec<String> =
        std::fs::read_dir(&seen).unwrap().map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap()).collect();
    assert_eq!(seen.iter().map(|s| s.trim()).collect::<Vec<_>>(), ["2", "2"], "the two adds overlapped");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn a_branch_left_without_a_worktree_goes_once_its_thread_has_no_session() {
    let Some(repo) = repo("worktrees-orphans") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    // A daemon checkout left without its directory, as after a daemon restart.
    for t in ["a", "b", "c"] {
        let path = worktrees.checkout(&thread(t)).await.unwrap().cwd;
        if t == "c" {
            commit(&path, "work of c");
        }
        std::fs::remove_dir_all(path).unwrap();
    }
    run(&repo, &["branch", "ants/dev-a/hand"]);
    run(&repo, &["branch", "ants/dev-b/a"]);
    let mut asked = Vec::new();
    let pruned = worktrees
        .prune(async |t: &ThreadId| {
            asked.push(t.clone());
            *t != thread("b")
        })
        .await;
    assert_eq!(pruned, Pruned::default(), "no worktree removed");
    assert_eq!(asked, [thread("a"), thread("b")], "a branch with commits is not taken for an expired thread");
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(
        branches.lines().collect::<Vec<_>>(),
        ["ants/dev-a/b", "ants/dev-a/c", "ants/dev-a/hand", "ants/dev-b/a"],
        "a's goes; b's thread has a session, c's holds a commit, and hand-named and another ant's branches stay"
    );
    let path = worktrees.checkout(&thread("b")).await.unwrap().cwd;
    assert_eq!(run(&path, &["branch", "--show-current"]).trim(), "ants/dev-a/b", "the branch is checked out");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn orphan_sweep_keeps_hand_named_branches_and_linked_checkouts_but_deletes_only_a_daemon_orphan() {
    let Some(repo) = repo("worktrees-orphan-linked") else { return };
    let root = repo.parent().unwrap();
    let home = root.join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let live = worktrees.checkout(&thread("live")).await.unwrap().cwd;
    let task = "ants/dev-a/ants-task";
    run(&live, &["switch", "--quiet", "-c", task]);
    std::fs::write(live.join("unsaved"), "work on the hand-named task branch").unwrap();
    let unowned = "ants/dev-a/existing";
    run(&repo, &["branch", unowned]);
    let existing = worktrees.checkout(&thread("existing")).await.unwrap().cwd;
    assert_eq!(run(&existing, &["branch", "--show-current"]).trim(), unowned);
    std::fs::remove_dir_all(&existing).unwrap();
    let linked = thread("linked");
    let linked_path = worktrees.checkout(&linked).await.unwrap().cwd;
    std::fs::remove_dir_all(&linked_path).unwrap();
    run(&repo, &["worktree", "prune"]);
    let linked_branch = worktrees.branch(&linked);
    let other = root.join("other-checkout");
    run(&repo, &["worktree", "add", "--quiet", other.to_str().unwrap(), &linked_branch]);
    let orphan = thread("orphan");
    let orphan_path = worktrees.checkout(&orphan).await.unwrap().cwd;
    std::fs::remove_dir_all(&orphan_path).unwrap();
    let head = run(&repo, &["rev-parse", "HEAD"]);
    let mut asked = Vec::new();
    worktrees
        .prune_orphans(async |t: &ThreadId| {
            asked.push(t.clone());
            true
        })
        .await;
    assert_eq!(asked, [linked, orphan.clone()], "unowned branches are never considered orphans");
    assert_eq!(run(&live, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{task}"));
    assert_eq!(run(&live, &["rev-parse", "HEAD"]), head);
    assert_eq!(std::fs::read_to_string(live.join("unsaved")).unwrap(), "work on the hand-named task branch");
    assert_eq!(run(&other, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{linked_branch}"));
    assert_eq!(run(&other, &["rev-parse", "HEAD"]), head);
    assert!(worktrees.has_branch(unowned).await, "an existing branch checked out by the daemon stays unowned");
    assert!(!worktrees.has_branch(&worktrees.branch(&orphan)).await, "only the true orphan goes");
    std::fs::rename(&other, root.join("offline")).unwrap();
    worktrees.prune_orphans(async |_: &ThreadId| true).await;
    assert!(worktrees.has_branch(&linked_branch).await, "an offline linked checkout still claims its branch");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn orphan_sweep_keeps_reftable_linked_checkouts_but_deletes_a_true_orphan() {
    if !ants_test_support::have("git") {
        return;
    }
    let root = ants_test_support::scratch_dir("worktrees-orphan-reftable").canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let output = Command::new("git")
        .args(["init", "--quiet", "--initial-branch=main", "--ref-format=reftable"])
        .current_dir(&repo)
        .output()
        .unwrap();
    if !output.status.success() && String::from_utf8_lossy(&output.stderr).contains("unknown option") {
        std::fs::remove_dir_all(root).unwrap();
        return;
    }
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    std::fs::write(repo.join("file"), "one").unwrap();
    run(&repo, &["add", "."]);
    commit(&repo, "first");
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let linked = thread("linked");
    let linked_path = worktrees.checkout(&linked).await.unwrap().cwd;
    std::fs::remove_dir_all(&linked_path).unwrap();
    run(&repo, &["worktree", "prune"]);
    let linked_branch = worktrees.branch(&linked);
    let other = root.join("other");
    run(&repo, &["worktree", "add", "--quiet", other.to_str().unwrap(), &linked_branch]);
    std::fs::write(other.join("unsaved"), "work on the linked branch").unwrap();
    let orphan = thread("orphan");
    let orphan_path = worktrees.checkout(&orphan).await.unwrap().cwd;
    std::fs::remove_dir_all(&orphan_path).unwrap();
    let tip = run(&repo, &["rev-parse", "HEAD"]);
    let mut asked = Vec::new();
    worktrees
        .prune_orphans(async |t: &ThreadId| {
            asked.push(t.clone());
            true
        })
        .await;
    assert_eq!(asked, [linked, orphan.clone()]);
    assert_eq!(run(&other, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{linked_branch}"));
    assert_eq!(run(&other, &["rev-parse", "HEAD"]), tip);
    assert_eq!(std::fs::read_to_string(other.join("unsaved")).unwrap(), "work on the linked branch");
    assert!(worktrees.has_branch(&linked_branch).await);
    assert!(!worktrees.has_branch(&worktrees.branch(&orphan)).await, "only the true orphan goes");
    run(&other, &["checkout", "--quiet", "--detach"]);
    worktrees.prune_orphans(async |_: &ThreadId| true).await;
    assert!(!worktrees.has_branch(&linked_branch).await, "a detached reftable HEAD no longer claims the branch");
    assert_eq!(run(&other, &["rev-parse", "HEAD"]), tip);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn orphan_sweep_keeps_an_offline_reftable_checkout_with_unreadable_head() {
    if !ants_test_support::have("git") {
        return;
    }
    let root = ants_test_support::scratch_dir("worktrees-orphan-reftable-unreadable").canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir(&repo).unwrap();
    let output = Command::new("git")
        .args(["init", "--quiet", "--initial-branch=main", "--ref-format=reftable"])
        .current_dir(&repo)
        .output()
        .unwrap();
    if !output.status.success() && String::from_utf8_lossy(&output.stderr).contains("unknown option") {
        std::fs::remove_dir_all(root).unwrap();
        return;
    }
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    std::fs::write(repo.join("file"), "one").unwrap();
    run(&repo, &["add", "."]);
    commit(&repo, "first");
    let worktrees = Worktrees::find(&ant(), &repo, &root.join("home")).await.unwrap();
    let orphan = thread("orphan");
    let path = worktrees.checkout(&orphan).await.unwrap().cwd;
    std::fs::remove_dir_all(&path).unwrap();
    run(&repo, &["worktree", "prune"]);
    let branch = worktrees.branch(&orphan);
    let other = root.join("other");
    run(&repo, &["worktree", "add", "--quiet", other.to_str().unwrap(), &branch]);
    let offline = root.join("offline");
    std::fs::rename(&other, &offline).unwrap();
    let table = repo.join(".git/worktrees/other/reftable/tables.list");
    let saved = table.with_extension("saved");
    std::fs::rename(&table, &saved).unwrap();
    std::fs::write(&table, "invalid\n").unwrap();
    worktrees.prune_orphans(async |_: &ThreadId| true).await;
    assert!(worktrees.has_branch(&branch).await, "an unreadable offline HEAD must not lose its branch");
    std::fs::rename(&saved, &table).unwrap();
    std::fs::rename(&offline, &other).unwrap();
    assert_eq!(run(&other, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{branch}"));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn orphan_sweep_recovers_an_empty_checkout_left_between_branch_creation_and_registration() {
    let Some(repo) = repo("worktrees-orphan-empty-checkout") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let (empty, nonempty) = (thread("empty"), thread("nonempty"));
    for t in [&empty, &nonempty] {
        std::fs::create_dir_all(worktrees.path(t)).unwrap();
        worktrees.create_owned_branch(&worktrees.branch(t), "HEAD", &mut None).await.unwrap();
    }
    std::fs::write(worktrees.path(&nonempty).join("unsaved"), "work").unwrap();
    worktrees.prune_orphans(async |t: &ThreadId| *t != empty).await;
    assert!(worktrees.path(&empty).is_dir(), "a live session keeps its interrupted checkout");
    assert!(worktrees.has_branch(&worktrees.branch(&empty)).await);
    worktrees.prune_orphans(async |_: &ThreadId| true).await;
    assert!(!worktrees.path(&empty).exists(), "an expired empty checkout is safely removed");
    assert!(!worktrees.has_branch(&worktrees.branch(&empty)).await);
    assert!(worktrees.path(&nonempty).is_dir());
    assert_eq!(std::fs::read_to_string(worktrees.path(&nonempty).join("unsaved")).unwrap(), "work");
    assert!(worktrees.has_branch(&worktrees.branch(&nonempty)).await);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn orphan_sweep_keeps_a_daemon_branch_deleted_and_recreated_by_hand() {
    let Some(repo) = repo("worktrees-orphan-recreated") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let thread = thread("a");
    let path = worktrees.checkout(&thread).await.unwrap().cwd;
    std::fs::remove_dir_all(path).unwrap();
    run(&repo, &["worktree", "prune"]);
    let branch = worktrees.branch(&thread);
    run(&repo, &["branch", "-D", &branch]);
    run(&repo, &["branch", &branch]);
    let tip = run(&repo, &["rev-parse", &branch]);
    worktrees.prune_orphans(async |_: &ThreadId| true).await;
    assert_eq!(run(&repo, &["rev-parse", &branch]), tip, "a hand-recreated branch is no longer daemon-owned");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn orphan_sweep_does_not_wait_on_an_unrelated_registration() {
    let Some(repo) = repo("worktrees-orphan-registration") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let orphan = thread("orphan");
    let path = worktrees.checkout(&orphan).await.unwrap().cwd;
    std::fs::remove_dir_all(path).unwrap();
    let stuck = repo.join(".git/worktrees/stuck");
    std::fs::create_dir(&stuck).unwrap();
    assert!(Command::new("mkfifo").arg(stuck.join("gitdir")).status().unwrap().success());
    std::fs::write(stuck.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    let list = tokio::time::timeout(Duration::from_secs(1), git(&repo, ["worktree", "list"])).await;
    assert!(list.is_err(), "git worktree list waits on the unrelated registration: {list:?}");
    tokio::time::timeout(Duration::from_secs(5), worktrees.prune_orphans(async |_: &ThreadId| true))
        .await
        .expect("an unrelated registration must not block orphan cleanup");
    assert!(!worktrees.has_branch(&worktrees.branch(&orphan)).await);
    std::fs::remove_dir_all(&stuck).unwrap();
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_workdir_outside_a_work_tree_is_shared() {
    if !ants_test_support::have("git") {
        return;
    }
    let dir = ants_test_support::scratch_dir("worktrees-bare").canonicalize().unwrap();
    run(&dir, &["init", "--quiet", "--bare"]);
    assert!(Worktrees::find(&ant(), &dir, &dir.join("home")).await.is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_repository_without_commits_is_shared_until_it_has_one() {
    if !ants_test_support::have("git") {
        return;
    }
    let dir = ants_test_support::scratch_dir("worktrees-empty").canonicalize().unwrap();
    let (repo, home) = (dir.join("repo"), dir.join("home"));
    std::fs::create_dir_all(repo.join("sub")).unwrap();
    std::fs::write(repo.join("sub/file"), "one").unwrap();
    run(&repo, &["init", "--quiet", "--initial-branch=main"]);
    let top = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let below = Worktrees::find(&"dev-b".parse().unwrap(), &repo.join("sub"), &dir.join("home-b")).await.unwrap();
    let (a, b, c) = (thread("a"), thread("b"), thread("c"));
    assert_eq!(top.checkout(&a).await.unwrap().cwd, repo, "an unborn HEAD");
    assert_eq!(below.checkout(&a).await.unwrap().cwd, repo.join("sub"), "below the top level");
    assert!(!home.join("worktrees").exists() && run(&repo, &["branch", "--list", "ants/*"]).is_empty());
    assert_eq!(top.prune(async |_: &ThreadId| true).await, Pruned::default());

    run(&repo, &["add", "."]);
    commit(&repo, "first");
    assert_eq!(top.checkout(&b).await.unwrap().cwd, home.join("worktrees/b"), "a new thread, once there is a commit");
    assert_eq!(top.checkout(&c).await.unwrap().cwd, home.join("worktrees/c"));
    assert_eq!(top.threads(), [b, c]);
    assert_eq!(below.checkout(&thread("d")).await.unwrap().cwd, dir.join("home-b/worktrees/d/sub"));
    assert_eq!(top.checkout(&a).await.unwrap().cwd, home.join("worktrees/a"), "only its stored session keeps it out");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn worktrees_default_on_for_concurrent_threads_in_a_git_workdir() {
    let Some(repo) = repo("worktrees-default") else { return };
    let sub = repo.join("sub");
    let outside = std::env::temp_dir();
    assert!(per_thread(&sub, 2, None).await, "unset, concurrent threads in a git workdir");
    assert!(!per_thread(&sub, 1, None).await, "unset, one thread at a time");
    assert!(!per_thread(Path::new("/"), 4, None).await, "unset, no git work tree");
    assert!(!per_thread(&sub, 2, Some(false)).await, "turned off");
    assert!(per_thread(&sub, 1, Some(true)).await && per_thread(&outside, 1, Some(true)).await, "turned on");
    std::fs::create_dir(repo.join("build")).unwrap();
    std::fs::write(repo.join(".gitignore"), "/build\n").unwrap();
    assert!(!per_thread(&repo.join("build"), 2, None).await, "unset, a workdir git ignores");
    let scratch = ants_test_support::scratch_dir("worktrees-default-scratch");
    assert!(!per_thread(&scratch, 4, None).await, "unset, the scratch dirs of tests in ants' ignored target/");
    std::fs::remove_dir_all(scratch).unwrap();
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[test]
fn concurrent_threads_share_a_git_workdir_only_with_worktrees_turned_off() {
    let dir = ants_test_support::scratch_dir("worktrees-shared");
    std::fs::create_dir_all(dir.join(".git")).unwrap();
    std::fs::create_dir_all(dir.join("sub")).unwrap();
    assert!(shares_git_workdir(&dir.join("sub"), 2, Some(false)));
    assert!(!shares_git_workdir(&dir.join("sub"), 2, None));
    assert!(!shares_git_workdir(&dir.join("sub"), 2, Some(true)));
    assert!(!shares_git_workdir(&dir.join("sub"), 1, Some(false)));
    std::fs::remove_dir(dir.join(".git")).unwrap();
    std::fs::write(dir.join(".git"), "gitdir: elsewhere").unwrap();
    assert!(shares_git_workdir(&dir, 4, Some(false)), "a worktree's .git is a file");
    assert!(!shares_git_workdir(Path::new("/"), 4, Some(false)));
    std::fs::remove_dir_all(dir).unwrap();
}

/// A bare repository `remote.git` beside `repo`, its `origin` with `main` pushed, the remote's `HEAD` set unless
/// `head` is false, and a clone `other` of it.
fn with_remote(repo: &Path, head: bool) -> (PathBuf, PathBuf) {
    let dir = repo.parent().unwrap();
    let remote = dir.join("remote.git");
    run(dir, &["init", "--quiet", "--bare", "--initial-branch=main", remote.to_str().unwrap()]);
    run(repo, &["remote", "add", "origin", remote.to_str().unwrap()]);
    if head {
        run(repo, &["push", "--quiet", "origin", "main"]);
        run(repo, &["remote", "set-head", "origin", "main"]);
    } else {
        // Since git 2.48 a fetch otherwise sets the remote's HEAD.
        run(repo, &["config", "remote.origin.followRemoteHEAD", "never"]);
        run(repo, &["push", "--quiet", "origin", "main"]);
    }
    run(dir, &["clone", "--quiet", remote.to_str().unwrap(), dir.join("other").to_str().unwrap()]);
    (remote, dir.join("other"))
}

#[tokio::test]
async fn upstream_fetch_uses_the_owning_ants_git_configuration() {
    let Some(repo) = repo("worktrees-owner-fetch") else { return };
    let home = repo.parent().unwrap().join("home");
    let (remote, other) = with_remote(&repo, true);
    commit(&other, "owner upstream");
    run(&other, &["push", "--quiet", "origin", "main"]);
    run(&repo, &["remote", "set-url", "origin", "owner-only"]);
    let env = crate::process::GitEnv::new(&std::collections::BTreeMap::from([
        ("GIT_CONFIG_COUNT".into(), "1".into()),
        ("GIT_CONFIG_KEY_0".into(), format!("url.{}.insteadOf", remote.display())),
        ("GIT_CONFIG_VALUE_0".into(), "owner-only".into()),
    ]));
    let trees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::Upstream).with_git_env(env);
    let path = trees.checkout(&thread("a")).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "owner upstream");
    assert_eq!(run(&repo, &["remote", "get-url", "origin"]).trim(), "owner-only");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn an_upstream_base_starts_the_branch_from_the_fetched_remote_default_branch() {
    let Some(repo) = repo("worktrees-upstream") else { return };
    let home = repo.parent().unwrap().join("home");
    let (_, other) = with_remote(&repo, true);
    commit(&other, "upstream work");
    run(&other, &["push", "--quiet", "origin", "main"]);
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::Upstream);
    assert_eq!(worktrees.remote().await.as_deref(), Some("origin"));
    let (a, b) = (thread("a"), thread("b"));
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "upstream work");
    assert_eq!(run(&repo, &["log", "-1", "--format=%s"]).trim(), "first", "the workdir's checkout is untouched");
    assert!(
        Command::new("git")
            .args(["config", "branch.ants/dev-a/a.remote"])
            .current_dir(&repo)
            .status()
            .is_ok_and(|s| !s.success())
    );
    assert_eq!(worktrees.ahead(&a).await, None, "the upstream commit is no commit of the thread");
    commit(&path, "work of a");
    let ahead = worktrees.ahead(&a).await.unwrap();
    assert_eq!((ahead.commits, ahead.upstream.as_deref()), (1, Some("origin/main")));
    assert_eq!(ahead.outside(), "the repository's HEAD or origin/main");
    worktrees.checkout(&b).await.unwrap();
    let pruned = worktrees.prune(async |_: &ThreadId| true).await;
    assert_eq!(pruned, Pruned { removed: 2, kept: vec![ahead] });
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.trim(), "ants/dev-a/a", "a branch with only upstream commits is deleted");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_head_base_counts_only_the_commits_the_remote_default_branch_lacks() {
    let Some(repo) = repo("worktrees-head-behind") else { return };
    let home = repo.parent().unwrap().join("home");
    let (_, other) = with_remote(&repo, true);
    for n in 0..3 {
        commit(&other, &format!("upstream work {n}"));
    }
    run(&other, &["push", "--quiet", "origin", "main"]);
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::Head);
    let a = thread("a");
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "first", "started from the repository's HEAD");
    run(&path, &["fetch", "--quiet", "origin"]);
    run(&path, &["reset", "--quiet", "--hard", "origin/main"]);
    assert_eq!(worktrees.ahead(&a).await, None, "the upstream commits are no commits of the thread");
    commit(&path, "work of a");
    assert_eq!(run(&repo, &["rev-list", "--count", "ants/dev-a/a", "--not", "HEAD"]).trim(), "4", "HEAD is behind");
    let ahead = worktrees.ahead(&a).await.unwrap();
    assert_eq!((ahead.commits, ahead.upstream.as_deref()), (1, Some("origin/main")));
    assert_eq!(
        ahead.holds_line(),
        "[ants] Branch ants/dev-a/a holds 1 commit not in the repository's HEAD or origin/main."
    );
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn default_worktrees_ignore_an_unmerged_checked_out_feature_branch() {
    let Some(repo) = repo("worktrees-default-feature") else { return };
    let home = repo.parent().unwrap().join("home");
    let (_, other) = with_remote(&repo, true);
    run(&repo, &["switch", "--quiet", "-c", "fix/unmerged"]);
    commit(&repo, "unmerged feature work");
    run(&repo, &["push", "--quiet", "--set-upstream", "origin", "fix/unmerged"]);
    let feature = run(&repo, &["rev-parse", "HEAD"]);
    commit(&other, "upstream main work");
    run(&other, &["push", "--quiet", "origin", "main"]);
    let main = run(&other, &["rev-parse", "HEAD"]);
    assert_ne!(feature, main);
    std::fs::write(repo.join("keep"), "uncommitted").unwrap();

    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    assert_eq!(worktrees.base, Base::Upstream);
    let path = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    assert_eq!(run(&path, &["rev-parse", "HEAD"]), main);
    assert!(!run(&path, &["log", "--format=%s"]).contains("unmerged feature work"));
    assert_eq!(run(&repo, &["branch", "--show-current"]).trim(), "fix/unmerged");
    assert_eq!(run(&repo, &["rev-parse", "HEAD"]), feature);
    assert_eq!(std::fs::read_to_string(repo.join("keep")).unwrap(), "uncommitted");
    let path = worktrees.with_base(Base::Head).checkout(&thread("b")).await.unwrap().cwd;
    assert_eq!(run(&path, &["rev-parse", "HEAD"]), feature, "explicit head still uses the checked-out feature");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn an_unknown_remote_default_does_not_start_from_the_checked_out_feature_upstream() {
    let Some(repo) = repo("worktrees-unknown-feature") else { return };
    let home = repo.parent().unwrap().join("home");
    let (_, other) = with_remote(&repo, false);
    run(&repo, &["switch", "--quiet", "-c", "fix/unmerged"]);
    commit(&repo, "local feature work");
    run(&repo, &["push", "--quiet", "--set-upstream", "origin", "fix/unmerged"]);
    let feature = run(&repo, &["rev-parse", "HEAD"]);
    run(&other, &["fetch", "--quiet", "origin"]);
    run(&other, &["switch", "--quiet", "--track", "origin/fix/unmerged"]);
    commit(&other, "upstream feature work");
    run(&other, &["push", "--quiet", "origin", "HEAD:refs/heads/fix/unmerged"]);
    let feature_upstream = run(&other, &["rev-parse", "HEAD"]);
    run(&other, &["switch", "--quiet", "main"]);
    commit(&other, "upstream main work");
    run(&other, &["push", "--quiet", "origin", "HEAD:refs/heads/main"]);
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::default());
    assert_eq!(worktrees.remote().await.as_deref(), Some("origin"));
    assert_eq!(
        run(&repo, &["rev-parse", "--symbolic-full-name", "@{upstream}"]).trim(),
        "refs/remotes/origin/fix/unmerged"
    );
    let path = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    assert_eq!(run(&path, &["rev-parse", "HEAD"]), feature, "unknown remote HEAD falls back to local HEAD");
    assert_ne!(run(&path, &["rev-parse", "HEAD"]), feature_upstream);
    assert_eq!(run(&repo, &["branch", "--show-current"]).trim(), "fix/unmerged");
    assert_eq!(run(&repo, &["rev-parse", "HEAD"]), feature);
    commit(&path, "thread work");
    let ahead = worktrees.ahead(&thread("a")).await.unwrap();
    assert_eq!((ahead.commits, ahead.upstream.as_deref()), (1, Some("origin/fix/unmerged")));
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn ants_sharing_a_repository_fetch_one_at_a_time() {
    let Some(repo) = repo("worktrees-upstream-shared") else { return };
    let root = repo.parent().unwrap().to_owned();
    let (_, other) = with_remote(&repo, true);
    commit(&other, "upstream work");
    run(&other, &["push", "--quiet", "origin", "main"]);
    let mut all = Vec::new();
    for i in 0..16 {
        let ant: UserId = format!("dev-{i}").parse().unwrap();
        let home = root.join(format!("home-{i}"));
        all.push(Worktrees::find(&ant, &repo, &home).await.unwrap().with_base(Base::Upstream));
    }
    let t = thread("t");
    let paths = futures::future::join_all(all.iter().map(|w| w.checkout(&t))).await;
    for path in paths {
        let path = path.unwrap().cwd;
        assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "upstream work", "{}", path.display());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_requests_waiting_on_one_fetch_reuse_its_result() {
    use std::os::unix::fs::PermissionsExt as _;

    let Some(repo) = repo("worktrees-upstream-coalesced") else { return };
    let dir = repo.parent().unwrap();
    let (_, other) = with_remote(&repo, true);
    commit(&other, "upstream work");
    run(&other, &["push", "--quiet", "origin", "main"]);
    let script = dir.join("upload-pack");
    let calls = dir.join("fetches");
    let started = dir.join("started");
    let release = dir.join("release");
    assert!(Command::new("mkfifo").arg(&release).status().unwrap().success());
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf 'fetch\\n' >> '{}'\nif [ ! -e '{}' ]; then : > '{}'; read -r answer < '{}'; fi\n\
             exec git upload-pack \"$@\"\n",
            calls.display(),
            started.display(),
            started.display(),
            release.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    run(&repo, &["config", "remote.origin.uploadpack", script.to_str().unwrap()]);
    let worktrees = Worktrees::find(&ant(), &repo, &dir.join("home")).await.unwrap();
    let a = worktrees.fetched_upstream("origin");
    let mut a = std::pin::pin!(a);
    assert!(futures::poll!(a.as_mut()).is_pending());
    tokio::time::timeout(Duration::from_secs(10), async {
        while !started.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let b = worktrees.fetched_upstream("origin");
    let c = worktrees.fetched_upstream("origin");
    let (mut b, mut c) = (std::pin::pin!(b), std::pin::pin!(c));
    assert!(futures::poll!(b.as_mut()).is_pending());
    assert!(futures::poll!(c.as_mut()).is_pending());
    std::fs::write(&release, "go\n").unwrap();
    let (a, b, c) = tokio::join!(a, b, c);
    assert_eq!(a.unwrap(), "refs/remotes/origin/main");
    assert_eq!(b.unwrap(), "refs/remotes/origin/main");
    assert_eq!(c.unwrap(), "refs/remotes/origin/main");
    assert_eq!(std::fs::read_to_string(&calls).unwrap().lines().count(), 1);
    assert_eq!(worktrees.fetched_upstream("origin").await.unwrap(), "refs/remotes/origin/main");
    assert_eq!(std::fs::read_to_string(&calls).unwrap().lines().count(), 2, "a later request fetches again");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_upstream_base_falls_back_to_head() {
    let Some(repo) = repo("worktrees-upstream-fallback") else { return };
    let home = repo.parent().unwrap().join("home");
    commit(&repo, "local work");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::Upstream);
    let path = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "local work", "no remote");

    let (remote, other) = with_remote(&repo, false);
    commit(&other, "upstream work");
    run(&other, &["push", "--quiet", "origin", "main"]);
    let path = worktrees.checkout(&thread("b")).await.unwrap().cwd;
    let shown = "the remote has no HEAD and main no upstream";
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "local work", "{shown}");

    run(&repo, &["branch", "--quiet", "--set-upstream-to=origin/main"]);
    let path = worktrees.checkout(&thread("c")).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "local work", "even main's upstream is not HEAD");

    std::fs::remove_dir_all(&remote).unwrap();
    let path = worktrees.checkout(&thread("d")).await.unwrap().cwd;
    assert_eq!(run(&path, &["log", "-1", "--format=%s"]).trim(), "local work", "the fetch fails");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_worktree_registered_by_hand_is_one_to_git() {
    let Some(repo) = repo("worktrees-by-hand") else { return };
    let home = repo.parent().unwrap().join("home");
    let log = repo.parent().unwrap().join("hook.log");
    hook(&repo, &format!("echo \"$* $(pwd)\" >> '{}'", log.display()));
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    assert!(worktrees.by_hand);
    let path = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    worktrees.checkout(&thread("b")).await.unwrap();
    let head = run(&repo, &["rev-parse", "HEAD"]);
    let zero = "0".repeat(head.trim().len());
    assert_eq!(
        std::fs::read_to_string(&log).unwrap().lines().next().unwrap(),
        format!("{zero} {} 1 {}", head.trim(), path.display()),
        "the post-checkout hook runs as for git worktree add"
    );
    assert_eq!(run(&path, &["status", "--porcelain"]), "", "checked out");
    assert_eq!(run(&path, &["rev-parse", "--show-toplevel"]).trim(), path.to_str().unwrap());
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    let entry = format!("worktree {}\nHEAD {}branch refs/heads/ants/dev-a/a\n", path.display(), head);
    assert!(listed.contains(&entry), "{listed}");
    assert!(!listed.contains("locked") && !listed.contains("prunable"), "{listed}");
    run(&repo, &["worktree", "prune"]);
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]), listed, "a prune keeps it");
    run(&repo, &["worktree", "remove", path.to_str().unwrap()]);
    assert!(!path.exists());
    std::fs::remove_dir_all(home.join("worktrees/b")).unwrap();
    assert!(run(&repo, &["worktree", "list", "--porcelain"]).contains("prunable"));
    run(&repo, &["worktree", "prune"]);
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 1);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn making_a_worktree_by_hand_reads_no_other_worktree_of_the_repository() {
    let Some(repo) = repo("worktrees-register-alone") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    assert!(worktrees.by_hand);
    let stuck = repo.join(".git/worktrees/stuck");
    std::fs::create_dir_all(&stuck).unwrap();
    assert!(Command::new("mkfifo").arg(stuck.join("gitdir")).status().unwrap().success());
    std::fs::write(stuck.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    let list = tokio::time::timeout(Duration::from_secs(1), git(&repo, ["worktree", "list"])).await;
    assert!(list.is_err(), "git worktree list reads every registration: {list:?}");
    let t = thread("new");
    let checkout = tokio::time::timeout(Duration::from_secs(5), worktrees.checkout(&t)).await;
    std::fs::remove_dir_all(&stuck).unwrap();
    if checkout.is_err() {
        std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
    }
    let path = checkout.expect("a new checkout reads another worktree's registration").unwrap().cwd;
    assert_eq!(path, home.join("worktrees/new"));
    assert_eq!(run(&path, &["branch", "--show-current"]).trim(), "ants/dev-a/new");
    assert_eq!(run(&path, &["status", "--porcelain"]), "");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn making_an_owned_worktree_with_git_checks_out_the_new_branch() {
    let Some(repo) = repo("worktrees-native-register") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees { by_hand: false, ..Worktrees::find(&ant(), &repo, &home).await.unwrap() };
    let t = thread("new");
    let path = worktrees.checkout(&t).await.unwrap().cwd;
    assert_eq!(path, home.join("worktrees/new"));
    assert_eq!(run(&path, &["branch", "--show-current"]).trim(), "ants/dev-a/new");
    assert_eq!(run(&path, &["status", "--porcelain"]), "");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_worktree_cut_short_while_made_is_made_again() {
    let Some(repo) = repo("worktrees-cut-short") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let a = thread("a");
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    // As left by a daemon killed before the worktree was unlocked: no .git file yet, which git would not add again.
    std::fs::remove_file(path.join(".git")).unwrap();
    std::fs::write(repo.join(".git/worktrees/a/locked"), "initializing").unwrap();
    assert!(run(&repo, &["worktree", "list", "--porcelain"]).contains("locked initializing"));
    assert_eq!(worktrees.checkout(&a).await.unwrap().cwd, path);
    assert_eq!(run(&path, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    let listed = run(&repo, &["worktree", "list", "--porcelain"]);
    assert_eq!(listed.matches("worktree ").count(), 2, "{listed}");
    assert!(!listed.contains("locked"), "{listed}");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_sparse_checkout_gets_its_worktrees_from_git() {
    let Some(repo) = repo("worktrees-sparse") else { return };
    let home = repo.parent().unwrap().join("home");
    std::fs::create_dir(repo.join("other")).unwrap();
    std::fs::write(repo.join("other/file"), "two").unwrap();
    run(&repo, &["add", "."]);
    commit(&repo, "other");
    run(&repo, &["sparse-checkout", "set", "sub"]);
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    assert!(!worktrees.by_hand, "git worktree add copies the sparse checkout");
    let path = worktrees.checkout(&thread("a")).await.unwrap().cwd;
    assert!(path.join("sub/file").is_file() && !path.join("other").exists(), "sparse as the repository");
    assert_eq!(run(&path, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn removing_a_worktree_reads_no_other_worktree_of_the_repository() {
    let Some(repo) = repo("worktrees-remove-alone") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    let (a, b) = (thread("a"), thread("b"));
    worktrees.checkout(&a).await.unwrap();
    worktrees.checkout(&b).await.unwrap();
    worktrees.describe(&a, "the work of a").await.unwrap();
    assert!(worktrees.description(&a).await.is_some());
    commit(&home.join("worktrees/b"), "work of b");
    // A branch of the ant without a worktree, which HEAD is on: kept.
    run(&repo, &["switch", "--quiet", "--create", "ants/dev-a/c"]);
    // A worktree whose gitdir file nobody writes to: git reading every worktree of the repository waits for it.
    let stuck = repo.join(".git/worktrees/stuck");
    std::fs::create_dir(&stuck).unwrap();
    assert!(Command::new("mkfifo").arg(stuck.join("gitdir")).status().unwrap().success());
    let list = tokio::time::timeout(Duration::from_secs(1), git(&repo, ["worktree", "list"])).await;
    assert!(list.is_err(), "git worktree list reads every worktree: {list:?}");
    let pruned = tokio::time::timeout(Duration::from_secs(60), worktrees.prune(async |_: &ThreadId| true)).await;
    let ahead = Branch { thread: b.clone(), name: "ants/dev-a/b".to_owned(), commits: 1, upstream: None };
    assert_eq!(pruned.expect("the removals read other worktrees"), Pruned { removed: 2, kept: vec![ahead] });
    std::fs::remove_dir_all(&stuck).unwrap();
    assert!(worktrees.threads().is_empty());
    assert_eq!(run(&repo, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 1);
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.lines().collect::<Vec<_>>(), ["ants/dev-a/b", "ants/dev-a/c"]);
    let config = Command::new("git").args(["config", "--get-regexp", "^branch\\.ants/"]).current_dir(&repo).output();
    assert_eq!(String::from_utf8(config.unwrap().stdout).unwrap(), "", "a's description is gone");
    assert!(!repo.join(".git/logs/refs/heads/ants/dev-a/a").exists(), "a's reflog is gone");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_build_output_goes_under_the_worktree_lock_so_a_prompt_waits_for_it() {
    let Some(repo) = repo("worktrees-build-output") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Arc::new(Worktrees::find(&ant(), &repo, &home).await.unwrap());
    let a = thread("a");
    let path = worktrees.checkout(&a).await.unwrap().cwd;
    let target = path.join("target");
    std::fs::write(path.join(".gitignore"), "target/\n").unwrap();
    std::fs::create_dir_all(target.join("debug")).unwrap();
    std::fs::write(target.join("debug/big"), "build").unwrap();
    std::fs::write(target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();

    let busy = async |_: &ThreadId| false;
    assert!(!worktrees.delete_build_output(&a, target.clone(), Duration::ZERO, busy).await.unwrap());
    assert!(target.join("debug/big").exists(), "work in flight keeps it");

    let prompt = std::sync::Mutex::new(None);
    let idle = async |thread: &ThreadId| {
        let started = tokio::spawn(worktrees.clone().checkout_for_prompt(thread.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!started.is_finished(), "a prompt's checkout waits for the deletion");
        *prompt.lock().unwrap() = Some(started);
        true
    };
    assert!(worktrees.delete_build_output(&a, target.clone(), Duration::ZERO, idle).await.unwrap());
    assert!(!target.exists() && path.join("sub/file").exists(), "the build output goes, the source stays");
    let started = prompt.lock().unwrap().take().unwrap();
    assert_eq!(started.await.unwrap().unwrap().cwd, path);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}
