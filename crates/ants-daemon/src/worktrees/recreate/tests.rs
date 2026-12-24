//! A worktree removed is made again on the branch it was on: from the remote while that has the branch, else from
//! `worktree_base`, a custom branch kept as it is where it holds commits the remote lacks, a detached `HEAD` on the
//! thread's own branch, and the `[ants]` line each says.

use super::*;
use crate::test_support::{commit, repo, run};
use crate::worktrees::verify::Evidence;
use crate::worktrees::{Outcome, Verdict};

fn ant() -> ants_proto::UserId {
    "dev-a".parse().unwrap()
}

fn thread(name: &str) -> ThreadId {
    name.parse().unwrap()
}

/// A repository with a bare `origin` holding `main`, a clone `other` of it, and the ant's worktrees of the repository.
struct Fx {
    repo: PathBuf,
    home: PathBuf,
    other: PathBuf,
    remote: PathBuf,
    worktrees: Worktrees,
}

async fn fixture(name: &str, base: Base) -> Option<Fx> {
    let repo = repo(name)?;
    let dir = repo.parent().unwrap().to_owned();
    let remote = dir.join("remote.git");
    let other = dir.join("other");
    run(&dir, &["init", "--quiet", "--bare", "--initial-branch=main", remote.to_str().unwrap()]);
    run(&repo, &["remote", "add", "origin", remote.to_str().unwrap()]);
    run(&repo, &["push", "--quiet", "origin", "main"]);
    run(&repo, &["remote", "set-head", "origin", "main"]);
    run(&dir, &["clone", "--quiet", remote.to_str().unwrap(), other.to_str().unwrap()]);
    let home = dir.join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(base);
    Some(Fx { repo, home, other, remote, worktrees })
}

impl Fx {
    async fn checkout(&self, name: &str) -> Checkout {
        self.worktrees.checkout(&thread(name)).await.unwrap()
    }

    /// Remove the thread's worktree as the sweeper does, which must find nothing lost.
    async fn remove(&self, name: &str) {
        let t = thread(name);
        let fetched = self.worktrees.fetch_remotes().await;
        let verdict = self.worktrees.verify(&t, &Evidence { fetched: &fetched, task: None, checks: None }).await;
        let Verdict::Safe(verified) = verdict else { panic!("{verdict:?}") };
        let outcome =
            self.worktrees.remove_verified(&t, &verified, async |_: &ThreadId| true, async |_| Ok(())).await.unwrap();
        assert_eq!(outcome, Outcome::Removed);
        assert!(!self.home.join("worktrees").join(name).exists());
    }

    fn worktree(&self, name: &str) -> PathBuf {
        self.home.join("worktrees").join(name)
    }

    /// The abbreviated commit `rev` is at, as the `[ants]` line names it.
    fn short(&self, rev: &str) -> String {
        short(&self.repo, rev)
    }

    fn branches(&self) -> Vec<String> {
        let all = run(&self.repo, &["branch", "--list", "--format=%(refname:short)"]);
        all.lines().map(str::to_owned).collect()
    }
}

#[tokio::test]
async fn a_branch_the_remote_has_comes_back_from_it() {
    let Some(fx) = fixture("recreate-remote", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    assert_eq!(a.recreated, None, "a new thread's worktree is not made again");
    commit(&a.cwd, "work of a");
    run(&a.cwd, &["push", "--quiet", "origin", "HEAD"]);
    fx.remove("a").await;
    assert_eq!(fx.branches(), ["main"], "the thread's own branch went with the worktree");
    assert!(fx.worktrees.state().removed(&thread("a")).is_some());

    let again = fx.checkout("a").await;
    assert_eq!(again.cwd, a.cwd, "the same directory, so its session is resumed");
    let recreated =
        Recreated::FromRemote { branch: "ants/dev-a/a".to_owned(), remote_ref: "origin/ants/dev-a/a".to_owned() };
    assert_eq!(again.recreated, Some(recreated.clone()));
    assert_eq!(
        recreated.line(),
        "[ants] This thread's earlier worktree was removed and recreated on branch ants/dev-a/a from \
         origin/ants/dev-a/a."
    );
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "work of a");
    assert_eq!(run(&again.cwd, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    assert_eq!(fx.worktrees.state().removed(&thread("a")), None, "made again once");
    assert_eq!(fx.checkout("a").await.recreated, None);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_custom_branch_comes_back_at_the_remotes_tip_where_it_lost_nothing() {
    let Some(fx) = fixture("recreate-custom", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    run(&a.cwd, &["switch", "--quiet", "-c", "fix/custom"]);
    commit(&a.cwd, "work of a");
    run(&a.cwd, &["push", "--quiet", "origin", "fix/custom"]);
    fx.remove("a").await;
    assert_eq!(fx.branches(), ["fix/custom", "main"], "a custom branch is not the worktree's to delete");
    let removed = fx.worktrees.state().removed(&thread("a")).unwrap();
    assert_eq!((removed.branch.as_str(), removed.detached), ("fix/custom", false));

    run(&fx.other, &["fetch", "--quiet", "origin"]);
    run(&fx.other, &["switch", "--quiet", "fix/custom"]);
    commit(&fx.other, "work of someone else");
    run(&fx.other, &["push", "--quiet", "origin", "fix/custom"]);

    let again = fx.checkout("a").await;
    let recreated =
        Recreated::FromRemote { branch: "fix/custom".to_owned(), remote_ref: "origin/fix/custom".to_owned() };
    assert_eq!(again.recreated, Some(recreated));
    assert_eq!(run(&again.cwd, &["branch", "--show-current"]).trim(), "fix/custom");
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "work of someone else");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_custom_branch_with_commits_the_remote_lacks_is_checked_out_as_it_is() {
    let Some(fx) = fixture("recreate-local", Base::Head).await else { return };
    run(&fx.repo, &["branch", "fix/custom"]);
    run(
        &fx.repo,
        &["worktree", "add", "--quiet", fx.repo.parent().unwrap().join("side").to_str().unwrap(), "fix/custom"],
    );
    commit(&fx.repo.parent().unwrap().join("side"), "local work");
    run(&fx.repo, &["worktree", "remove", "--force", fx.repo.parent().unwrap().join("side").to_str().unwrap()]);
    let a = thread("a");
    let removed = Removed { branch: "fix/custom".to_owned(), detached: false, removed_at: Utc::now() };
    fx.worktrees.state().record_removed(&a, removed);

    let again = fx.checkout("a").await;
    assert_eq!(
        again.recreated,
        Some(Recreated::FromLocal { branch: "fix/custom".to_owned(), remote: Some("origin".to_owned()) })
    );
    assert!(again.recreated.unwrap().line().contains("on branch fix/custom, which holds commits origin lacks"));
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "local work", "no commit is lost");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

fn short(repo: &Path, rev: &str) -> String {
    run(repo, &["rev-parse", "--short=8", rev]).trim().to_owned()
}

#[tokio::test]
async fn a_custom_branch_ahead_of_the_fetched_branch_names_the_ref_compared() {
    let Some(fx) = fixture("recreate-local-ahead", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    run(&a.cwd, &["switch", "--quiet", "-c", "fix/custom"]);
    run(&a.cwd, &["push", "--quiet", "origin", "fix/custom"]);
    commit(&a.cwd, "work published on another branch");
    run(&a.cwd, &["push", "--quiet", "origin", "HEAD:refs/heads/fix/backup"]);
    let tip = run(&a.cwd, &["rev-parse", "HEAD"]);
    fx.remove("a").await;

    let again = fx.checkout("a").await;
    assert_eq!(run(&again.cwd, &["rev-parse", "HEAD"]), tip);
    assert_eq!(
        again.recreated.unwrap().line(),
        "[ants] This thread's earlier worktree was removed and recreated on branch fix/custom, which holds commits \
         origin/fix/custom lacks, as it was."
    );
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_branch_the_remote_dropped_starts_again_from_the_worktree_base() {
    let Some(fx) = fixture("recreate-base", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    run(&a.cwd, &["push", "--quiet", "origin", "HEAD"]);
    fx.remove("a").await;
    run(&fx.remote, &["branch", "--delete", "--force", "ants/dev-a/a"]);
    commit(&fx.repo, "work on main");

    let again = fx.checkout("a").await;
    let recreated = Recreated::FromBase {
        branch: "ants/dev-a/a".to_owned(),
        wanted: "ants/dev-a/a".to_owned(),
        base: Base::Head,
        start_ref: "HEAD".to_owned(),
        commit: fx.short("HEAD"),
        remote_missing: Some("origin".to_owned()),
        was_detached: false,
    };
    assert_eq!(again.recreated, Some(recreated.clone()));
    assert_eq!(
        recreated.line(),
        format!(
            "[ants] This thread's earlier worktree was removed and recreated on branch ants/dev-a/a from worktree_base: \
             HEAD at {} (origin no longer had ants/dev-a/a).",
            fx.short("HEAD")
        )
    );
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "work on main");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn an_upstream_base_starts_from_the_remotes_default_branch() {
    let Some(fx) = fixture("recreate-upstream", Base::Upstream).await else { return };
    let a = fx.checkout("a").await;
    fx.remove("a").await;
    commit(&fx.other, "upstream work");
    run(&fx.other, &["push", "--quiet", "origin", "main"]);
    commit(&fx.repo, "local work");

    let again = fx.checkout("a").await;
    let recreated = again.recreated.unwrap();
    let Recreated::FromBase { base, start_ref, remote_missing, .. } = &recreated else { panic!("{recreated:?}") };
    assert_eq!((*base, start_ref.as_str(), remote_missing.as_deref()), (Base::Upstream, "origin/main", Some("origin")));
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "upstream work", "not the stale local HEAD");
    assert_eq!(
        recreated.line(),
        format!(
            "[ants] This thread's earlier worktree was removed and recreated on branch ants/dev-a/a from worktree_base: \
             origin/main at {} (origin no longer had ants/dev-a/a).",
            fx.short("origin/main")
        )
    );
    assert_eq!(again.cwd, a.cwd);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn recreation_with_an_unknown_remote_default_uses_head_not_the_feature_upstream() {
    let Some(fx) = fixture("recreate-unknown-feature", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    run(&a.cwd, &["push", "--quiet", "origin", "HEAD"]);
    fx.remove("a").await;
    run(&fx.remote, &["branch", "--delete", "--force", "ants/dev-a/a"]);
    run(&fx.repo, &["switch", "--quiet", "-c", "fix/unmerged"]);
    commit(&fx.repo, "local feature work");
    run(&fx.repo, &["push", "--quiet", "--set-upstream", "origin", "fix/unmerged"]);
    let feature = run(&fx.repo, &["rev-parse", "HEAD"]);
    run(&fx.other, &["fetch", "--quiet", "origin"]);
    run(&fx.other, &["switch", "--quiet", "--track", "origin/fix/unmerged"]);
    commit(&fx.other, "upstream feature work");
    run(&fx.other, &["push", "--quiet", "origin", "HEAD:refs/heads/fix/unmerged"]);
    run(&fx.repo, &["config", "remote.origin.followRemoteHEAD", "never"]);
    run(&fx.repo, &["symbolic-ref", "--delete", "refs/remotes/origin/HEAD"]);
    let worktrees = Worktrees::find(&ant(), &fx.repo, &fx.home).await.unwrap().with_base(Base::Upstream);
    let again = worktrees.checkout(&thread("a")).await.unwrap();
    assert_eq!(run(&again.cwd, &["rev-parse", "HEAD"]), feature);
    let recreated = again.recreated.unwrap();
    assert!(recreated.line().contains("HEAD at "));
    assert!(recreated.line().contains("the remote's default branch unavailable"));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_detached_head_comes_back_on_the_threads_own_branch() {
    let Some(fx) = fixture("recreate-detached", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    run(&a.cwd, &["checkout", "--quiet", "--detach"]);
    fx.remove("a").await;
    let removed = fx.worktrees.state().removed(&thread("a")).unwrap();
    assert!(removed.detached);

    let again = fx.checkout("a").await;
    let recreated = again.recreated.unwrap();
    let Recreated::FromBase { branch, was_detached, remote_missing, .. } = &recreated else { panic!("{recreated:?}") };
    assert_eq!((branch.as_str(), *was_detached, remote_missing.as_deref()), ("ants/dev-a/a", true, Some("origin")));
    assert_eq!(
        recreated.line(),
        format!(
            "[ants] This thread's earlier worktree (detached HEAD) was removed and recreated on branch ants/dev-a/a \
             from worktree_base: HEAD at {}.",
            fx.short("HEAD")
        )
    );
    assert_eq!(run(&again.cwd, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_branch_checked_out_elsewhere_gives_way_to_the_threads_own() {
    let Some(fx) = fixture("recreate-elsewhere", Base::Head).await else { return };
    let removed = Removed { branch: "main".to_owned(), detached: false, removed_at: Utc::now() };
    fx.worktrees.state().record_removed(&thread("a"), removed);
    let again = fx.checkout("a").await;
    let recreated = Recreated::FromRemote { branch: "ants/dev-a/a".to_owned(), remote_ref: "origin/main".to_owned() };
    assert_eq!(again.recreated, Some(recreated), "main stays checked out in the repository");
    assert_eq!(run(&again.cwd, &["branch", "--show-current"]).trim(), "ants/dev-a/a");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn with_no_remote_the_branch_starts_from_head_and_says_so() {
    let Some(repo) = repo("recreate-no-remote") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap().with_base(Base::default());
    let a = thread("a");
    let first = worktrees.checkout(&a).await.unwrap();
    commit(&first.cwd, "merged work");
    run(&repo, &["merge", "--quiet", "ants/dev-a/a"]);
    let fetched = worktrees.fetch_remotes().await;
    let Verdict::Safe(verified) = worktrees.verify(&a, &Evidence { fetched: &fetched, task: None, checks: None }).await
    else {
        panic!("not safe")
    };
    worktrees.remove_verified(&a, &verified, async |_: &ThreadId| true, async |_| Ok(())).await.unwrap();

    let again = worktrees.checkout(&a).await.unwrap();
    let recreated = again.recreated.unwrap();
    assert_eq!(
        recreated.line(),
        format!(
            "[ants] This thread's earlier worktree was removed and recreated on branch ants/dev-a/a from worktree_base: \
             HEAD at {}, the remote's default branch unavailable.",
            short(&repo, "HEAD")
        )
    );
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "merged work");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_worktree_deleted_by_hand_is_made_again_on_the_threads_own_branch() {
    let Some(fx) = fixture("recreate-gone", Base::Head).await else { return };
    let a = fx.checkout("a").await;
    commit(&a.cwd, "work of a");
    run(&a.cwd, &["push", "--quiet", "origin", "HEAD"]);
    std::fs::remove_dir_all(fx.worktree("a")).unwrap();
    let t = thread("a");
    fx.worktrees.gone(&t, &a.cwd);
    assert!(fx.worktrees.state().removed(&t).is_some());

    let again = fx.checkout("a").await;
    assert!(matches!(again.recreated, Some(Recreated::FromRemote { .. })), "{:?}", again.recreated);
    assert_eq!(run(&again.cwd, &["log", "-1", "--format=%s"]).trim(), "work of a");

    // Neither a worktree that is there, nor a directory outside the thread's, is noted.
    fx.worktrees.gone(&t, &again.cwd);
    fx.worktrees.gone(&thread("b"), &fx.repo);
    assert_eq!((fx.worktrees.state().removed(&t), fx.worktrees.state().removed(&thread("b"))), (None, None));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_branch_name_git_does_not_take_is_not_followed() {
    let Some(fx) = fixture("recreate-name", Base::Head).await else { return };
    for name in ["--upload-pack=x", "a..b", "x y"] {
        let removed = Removed { branch: name.to_owned(), detached: false, removed_at: Utc::now() };
        fx.worktrees.state().record_removed(&thread("a"), removed);
        let again = fx.checkout("a").await;
        assert_eq!(run(&again.cwd, &["branch", "--show-current"]).trim(), "ants/dev-a/a", "{name}");
        fx.remove("a").await;
    }
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_dropped_branch_checked_out_elsewhere_is_named_as_the_one_the_remote_lacked() {
    let Some(fx) = fixture("recreate-wanted", Base::Head).await else { return };
    run(&fx.repo, &["branch", "fix/custom"]);
    let side = fx.repo.parent().unwrap().join("side");
    run(&fx.repo, &["worktree", "add", "--quiet", side.to_str().unwrap(), "fix/custom"]);
    let removed = Removed { branch: "fix/custom".to_owned(), detached: false, removed_at: Utc::now() };
    fx.worktrees.state().record_removed(&thread("a"), removed);

    let again = fx.checkout("a").await;
    let recreated = again.recreated.unwrap();
    let Recreated::FromBase { branch, wanted, .. } = &recreated else { panic!("{recreated:?}") };
    assert_eq!((branch.as_str(), wanted.as_str()), ("ants/dev-a/a", "fix/custom"));
    assert_eq!(
        recreated.line(),
        format!(
            "[ants] This thread's earlier worktree was removed and recreated on branch ants/dev-a/a from worktree_base: \
             HEAD at {} (origin no longer had fix/custom).",
            fx.short("HEAD")
        )
    );
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn with_no_remote_a_branch_holding_commits_is_kept_as_worktree_base_lacks_them() {
    let Some(repo) = repo("recreate-no-remote-local") else { return };
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    run(&repo, &["branch", "fix/custom"]);
    let side = repo.parent().unwrap().join("side");
    run(&repo, &["worktree", "add", "--quiet", side.to_str().unwrap(), "fix/custom"]);
    commit(&side, "local work");
    run(&repo, &["worktree", "remove", "--force", side.to_str().unwrap()]);
    let removed = Removed { branch: "fix/custom".to_owned(), detached: false, removed_at: Utc::now() };
    worktrees.state().record_removed(&thread("a"), removed);

    let again = worktrees.checkout(&thread("a")).await.unwrap();
    let recreated = again.recreated.unwrap();
    assert_eq!(recreated, Recreated::FromLocal { branch: "fix/custom".to_owned(), remote: None });
    assert!(recreated.line().ends_with("on branch fix/custom, which holds commits worktree_base lacks, as it was."));
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}
