//! What the verifier of a worktree keeps and lets go: a clean worktree whose commits are pushed, or none, or merged by a
//! pull request, is safe to remove; one with uncommitted or untracked files (not ignored build outputs), a merge, rebase
//! or lock, an unpushed commit on a custom branch, on a detached `HEAD` or on the thread's own branch beside another, a
//! commit made after the pull request merged, a remote that could not be fetched, or a pull request not known to have
//! merged (no trail, none saved, no head commit reported) is kept, saying why. Then the removal: it checks again, drops
//! the worktree and the thread's own branch only, and notes the branch the worktree was on.

use std::fmt::Write as _;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use ants_proto::{Link, MergedPull, Task, TaskDraft, UserId};
use ants_test_support::user;
use chrono::Utc;
use futures::future::BoxFuture;
use serde_json::{Value, json};

use super::*;
use crate::sense::Reads;
use crate::test_support::{commit, repo, run};

const PR: &str = "https://github.com/o/r/pull/7";

fn ant() -> UserId {
    "dev-a".parse().unwrap()
}

fn thread(name: &str) -> ThreadId {
    name.parse().unwrap()
}

/// A repository with `target/` ignored, a worktrees of the ant `dev-a` of it, and with `remote` a bare `origin` holding
/// `main`.
struct Fx {
    repo: PathBuf,
    home: PathBuf,
    worktrees: Worktrees,
}

async fn fixture(name: &str, remote: bool) -> Option<Fx> {
    let repo = repo(name)?;
    std::fs::write(repo.join(".gitignore"), "target/\n").unwrap();
    run(&repo, &["add", ".gitignore"]);
    commit(&repo, "ignore target");
    let dir = repo.parent().unwrap();
    if remote {
        add_remote(&repo, "origin");
        run(&repo, &["push", "--quiet", "origin", "main"]);
    }
    let home = dir.join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    Some(Fx { repo, home, worktrees })
}

/// A bare repository beside `repo` as its remote `name`.
fn add_remote(repo: &Path, name: &str) -> PathBuf {
    let bare = repo.parent().unwrap().join(format!("{name}.git"));
    run(repo, &["init", "--quiet", "--bare", "--initial-branch=main", bare.to_str().unwrap()]);
    run(repo, &["remote", "add", name, bare.to_str().unwrap()]);
    bare
}

fn head(dir: &Path) -> String {
    run(dir, &["rev-parse", "HEAD"]).trim().to_owned()
}

/// Run git ignoring its failure, as for a merge or rebase that stops on a conflict.
fn stops(dir: &Path, args: &[&str]) {
    let identity = ["-c", "user.name=t", "-c", "user.email=t@t"];
    let status = Command::new("git").args(identity).args(args).current_dir(dir).output().unwrap().status;
    assert!(!status.success(), "git {args:?} was to stop on a conflict");
}

fn task(links: Vec<Link>) -> Task {
    let mut draft = TaskDraft::new("Ship it", 2);
    draft.links = links;
    draft.task("ants-vd4.4".parse().unwrap(), &user("dev-a"), Utc::now()).unwrap()
}

fn pull(url: &str, merged: Option<MergedPull>) -> Link {
    Link::PullRequest { url: url.to_owned(), number: Some(7), merged }
}

fn merged(head: &str, merge: &str) -> MergedPull {
    MergedPull { head: Some(head.to_owned()), merge: Some(merge.to_owned()) }
}

impl Fx {
    /// The thread's worktree, made.
    async fn checkout(&self, name: &str) -> PathBuf {
        self.worktrees.checkout(&thread(name)).await.unwrap();
        self.home.join("worktrees").join(name)
    }

    async fn check(&self, name: &str, task: Option<&Task>, checks: Option<&PrChecks>) -> Verdict {
        let fetched = self.worktrees.fetch_remotes().await;
        self.worktrees.verify(&thread(name), &Evidence { fetched: &fetched, task, checks }).await
    }

    async fn verdict(&self, name: &str) -> Verdict {
        self.check(name, None, None).await
    }

    async fn safe(&self, name: &str) -> Verified {
        match self.verdict(name).await {
            Verdict::Safe(verified) => verified,
            Verdict::Kept(why) => panic!("kept: {why}"),
        }
    }

    async fn kept(&self, name: &str) -> String {
        match self.verdict(name).await {
            Verdict::Kept(why) => why,
            Verdict::Safe(_) => panic!("safe to remove"),
        }
    }

    async fn remove(&self, name: &str, verified: &Verified) -> Outcome {
        self.worktrees
            .remove_verified(&thread(name), verified, async |_: &ThreadId| true, async |_| Ok(()))
            .await
            .unwrap()
    }

    /// The branches of the repository, short names.
    fn branches(&self) -> Vec<String> {
        let all = run(&self.repo, &["branch", "--list", "--format=%(refname:short)"]);
        all.lines().map(str::to_owned).collect()
    }
}

/// What the trail `pr-blocked` is stood in by: tells `result` to each check, counting them, or that none is saved.
struct Pulls {
    result: Result<Value, String>,
    saved: bool,
    asked: AtomicUsize,
}

impl Pulls {
    fn checks(result: Result<Value, String>, saved: bool) -> (Arc<Self>, PrChecks) {
        let pulls = Arc::new(Self { result, saved, asked: AtomicUsize::new(0) });
        let checks = PrChecks { trails: Some(pulls.clone()), unasked: true, ..PrChecks::default() };
        (pulls, checks)
    }
}

impl TrailChecks for Pulls {
    fn check<'a>(&'a self, name: &'a str, args: Value, _: &'a Reads<'a>) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            assert_eq!(name, TRAIL);
            assert_eq!(args["pr"], 7);
            self.asked.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        })
    }

    fn saved<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { Ok(self.saved) })
    }
}

fn found(state: &str, head: Option<&str>, commit: &str) -> Value {
    json!({"output": "o/r#7", "done": true, "state": state, "commit": commit, "head": head})
}

#[tokio::test]
async fn a_clean_worktree_is_safe_with_no_commit_of_its_own_or_with_its_commits_pushed() {
    let Some(fx) = fixture("verify-clean", true).await else { return };
    let w = fx.checkout("a").await;
    fx.safe("a").await;
    commit(&w, "work");
    let why = fx.kept("a").await;
    assert_eq!(why, "1 commit on branch ants/dev-a/a not on a remote");
    run(&w, &["push", "--quiet", "origin", "ants/dev-a/a"]);
    fx.safe("a").await;
    commit(&w, "more");
    commit(&w, "and more");
    assert_eq!(fx.kept("a").await, "2 commits on branch ants/dev-a/a not on a remote");
}

#[tokio::test]
async fn ignored_build_outputs_go_with_the_worktree_but_a_file_git_does_not_ignore_does_not() {
    let Some(fx) = fixture("verify-ignored", true).await else { return };
    let w = fx.checkout("a").await;
    std::fs::create_dir_all(w.join("target/debug")).unwrap();
    std::fs::write(w.join("target/debug/big"), "build output").unwrap();
    fx.safe("a").await;
    std::fs::write(w.join("notes.txt"), "mine").unwrap();
    assert_eq!(fx.kept("a").await, "1 uncommitted change (1 untracked)");
    std::fs::create_dir_all(w.join("new/deep")).unwrap();
    std::fs::write(w.join("new/deep/file"), "mine").unwrap();
    assert_eq!(fx.kept("a").await, "2 uncommitted changes (2 untracked)");
}

#[tokio::test]
async fn modified_staged_deleted_and_renamed_files_are_uncommitted_changes() {
    let Some(fx) = fixture("verify-dirty", true).await else { return };
    let w = fx.checkout("a").await;
    std::fs::write(w.join("sub/file"), "edited").unwrap();
    assert_eq!(fx.kept("a").await, "1 uncommitted change");
    run(&w, &["add", "sub/file"]);
    assert_eq!(fx.kept("a").await, "1 uncommitted change", "staged");
    run(&w, &["reset", "--quiet", "--hard"]);
    fx.safe("a").await;
    run(&w, &["rm", "--quiet", "sub/file"]);
    assert_eq!(fx.kept("a").await, "1 uncommitted change", "deleted");
    run(&w, &["reset", "--quiet", "--hard"]);
    run(&w, &["mv", "sub/file", "sub/moved"]);
    assert_eq!(fx.kept("a").await, "1 uncommitted change", "a rename is one change, not two");
}

#[tokio::test]
async fn a_merge_or_rebase_in_progress_keeps_the_worktree() {
    let Some(fx) = fixture("verify-progress", true).await else { return };
    for (name, backend) in [("m", None), ("r", Some("--merge")), ("a", Some("--apply"))] {
        let w = fx.checkout(name).await;
        let own = format!("ants/dev-a/{name}");
        run(&w, &["switch", "--quiet", "-c", &format!("other-{name}")]);
        std::fs::write(w.join("sub/file"), "theirs").unwrap();
        commit(&w, "theirs");
        run(&w, &["switch", "--quiet", &own]);
        std::fs::write(w.join("sub/file"), "mine").unwrap();
        commit(&w, "mine");
        let other = format!("other-{name}");
        if let Some(backend) = backend {
            stops(&w, &["rebase", backend, &other]);
        } else {
            stops(&w, &["merge", &other]);
        }
        let why = fx.kept(name).await;
        assert_eq!(why, if backend.is_some() { "rebase in progress" } else { "merge in progress" });
    }
}

#[tokio::test]
async fn a_leftover_rebase_head_does_not_keep_a_clean_worktree_or_hide_unsaved_work() {
    let Some(fx) = fixture("verify-stale-rebase", true).await else { return };
    let w = fx.checkout("a").await;
    let admin = match fx.worktrees.registration_of(&w).unwrap() {
        Registration::Registered(admin) => admin,
        _ => panic!("not registered"),
    };
    let stale = admin.join("REBASE_HEAD");
    std::fs::write(&stale, head(&w)).unwrap();
    assert!(!admin.join("rebase-merge").exists());
    assert!(!admin.join("rebase-apply").exists());
    fx.safe("a").await;

    std::fs::write(w.join("notes.txt"), "unsaved").unwrap();
    assert_eq!(fx.kept("a").await, "1 uncommitted change (1 untracked)");
    std::fs::remove_file(w.join("notes.txt")).unwrap();

    commit(&w, "unpushed");
    assert_eq!(fx.kept("a").await, "1 commit on branch ants/dev-a/a not on a remote");
    run(&w, &["push", "--quiet", "origin", "ants/dev-a/a"]);
    assert!(stale.exists());

    let verified = fx.safe("a").await;
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert!(!w.exists());
    assert!(!fx.branches().iter().any(|branch| branch == "ants/dev-a/a"));
}

#[tokio::test]
async fn either_rebase_backend_keeps_the_worktree_without_rebase_head() {
    let Some(fx) = fixture("verify-rebase-backends", true).await else { return };
    for (name, backend) in [("merge", "rebase-merge"), ("apply", "rebase-apply")] {
        let w = fx.checkout(name).await;
        let admin = match fx.worktrees.registration_of(&w).unwrap() {
            Registration::Registered(admin) => admin,
            _ => panic!("not registered"),
        };
        std::fs::create_dir(admin.join(backend)).unwrap();
        assert!(!admin.join("REBASE_HEAD").exists());
        assert_eq!(fx.kept(name).await, "rebase in progress");
        assert!(w.exists());
        std::fs::write(admin.join("REBASE_HEAD"), head(&w)).unwrap();
        assert_eq!(fx.kept(name).await, "rebase in progress");
        std::fs::remove_dir(admin.join(backend)).unwrap();
        fx.safe(name).await;
    }
}

#[tokio::test]
async fn a_locked_worktree_is_kept() {
    let Some(fx) = fixture("verify-locked", true).await else { return };
    let w = fx.checkout("a").await;
    fx.safe("a").await;
    run(&fx.repo, &["worktree", "lock", "--reason", "mine", w.to_str().unwrap()]);
    assert_eq!(fx.kept("a").await, "worktree is locked");
    run(&fx.repo, &["worktree", "unlock", w.to_str().unwrap()]);
    fx.safe("a").await;
}

#[tokio::test]
async fn an_unpushed_commit_on_a_custom_branch_a_detached_head_or_the_threads_branch_keeps_the_worktree() {
    let Some(fx) = fixture("verify-tips", true).await else { return };
    let custom = fx.checkout("c").await;
    run(&custom, &["switch", "--quiet", "-c", "fix/custom"]);
    commit(&custom, "on custom");
    assert_eq!(fx.kept("c").await, "1 commit on branch fix/custom not on a remote");
    run(&custom, &["push", "--quiet", "origin", "fix/custom"]);
    fx.safe("c").await;

    let detached = fx.checkout("d").await;
    run(&detached, &["switch", "--quiet", "--detach"]);
    commit(&detached, "on nothing");
    let why = fx.kept("d").await;
    let short = &head(&detached)[..7];
    assert_eq!(why, format!("1 commit on detached HEAD ({short}) not on a remote"));

    let both = fx.checkout("b").await;
    commit(&both, "on the thread's branch");
    run(&both, &["switch", "--quiet", "-c", "elsewhere", "main"]);
    assert_eq!(fx.kept("b").await, "1 commit on branch ants/dev-a/b not on a remote", "its own branch counts too");
    run(&both, &["push", "--quiet", "origin", "ants/dev-a/b"]);
    fx.safe("b").await;
    commit(&both, "unpushed on elsewhere");
    let why = fx.kept("b").await;
    assert_eq!(why, "1 commit on branch elsewhere not on a remote");
}

#[tokio::test]
async fn a_repository_with_no_remote_loses_what_its_head_lacks() {
    let Some(fx) = fixture("verify-no-remote", false).await else { return };
    let w = fx.checkout("a").await;
    fx.safe("a").await;
    commit(&w, "work");
    assert_eq!(fx.kept("a").await, "1 commit on branch ants/dev-a/a (repository has no remote)");
    run(&fx.repo, &["merge", "--quiet", "ants/dev-a/a"]);
    fx.safe("a").await;
}

#[tokio::test]
async fn a_remote_that_cannot_be_fetched_proves_nothing() {
    let Some(fx) = fixture("verify-fetch", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    run(&w, &["push", "--quiet", "origin", "ants/dev-a/a"]);
    fx.safe("a").await;
    let gone = fx.repo.parent().unwrap().join("gone.git");
    run(&fx.repo, &["remote", "set-url", "origin", gone.to_str().unwrap()]);
    let why = fx.kept("a").await;
    assert!(why.starts_with("could not fetch remote origin (git fetch "), "{why}");
    assert!(why.contains("gone.git"), "Git's error is kept: {why}");
    assert!(
        run(&fx.repo, &["branch", "--remotes", "--list", "origin/ants/*"]).contains("origin/ants/dev-a/a"),
        "the stale ref is still there: the fetch failing is what keeps the worktree"
    );
}

#[tokio::test]
async fn remote_tips_beyond_the_windows_command_line_limit_still_count() {
    let Some(fx) = fixture("verify-many-tips", false).await else { return };
    let mut commits = String::new();
    for n in 1..=900 {
        writeln!(commits, "commit refs/heads/history\ncommitter T <t@t> {n} +0000\ndata 1\nx\n").unwrap();
    }
    run_with_input("git", &fx.repo, ["fast-import", "--quiet"], &[], None, commits.as_bytes()).await.unwrap();
    let mut tips: Vec<_> = run(&fx.repo, &["rev-list", "history"]).lines().map(str::to_owned).collect();
    assert_eq!(tips.len(), 900);
    let commit = head(&fx.repo);
    assert!(fx.worktrees.count_not(&commit, &tips).await.unwrap() > 0);
    tips.push(commit.clone());
    assert_eq!(fx.worktrees.count_not(&commit, &tips).await.unwrap(), 0);
}

#[tokio::test]
async fn a_ref_excluded_from_a_successful_fetch_cannot_prove_a_push_or_merge() {
    let Some(fx) = fixture("verify-excluded", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let sha = head(&w);
    run(&w, &["push", "--quiet", "origin", "HEAD:work"]);
    run(&fx.repo.parent().unwrap().join("origin.git"), &["branch", "-D", "work"]);
    let env = BTreeMap::from([
        ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        ("GIT_CONFIG_KEY_0".to_owned(), "remote.origin.fetch".to_owned()),
        ("GIT_CONFIG_VALUE_0".to_owned(), "^refs/heads/work".to_owned()),
    ]);
    let fetched = fx.worktrees.fetch_remotes_with(Some(&env), &mut HashSet::new()).await;
    assert_eq!(fetched.remotes(), ["origin"]);
    assert_eq!(run(&w, &["rev-parse", "origin/work"]).trim(), sha);
    let recorded = task(vec![pull(PR, Some(merged(&sha, &sha)))]);
    let evidence = Evidence { fetched: &fetched, task: Some(&recorded), checks: None };
    let Verdict::Kept(why) = fx.worktrees.verify(&thread("a"), &evidence).await else { panic!("stale proof") };
    assert!(why.contains("the merge commit of PR #7 is on no fetched remote"), "{why}");
}

#[tokio::test]
async fn a_later_owners_fetch_cannot_replace_the_first_owners_proof() {
    let Some(fx) = fixture("verify-interleaved", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "only on the second origin");
    let dir = fx.repo.parent().unwrap();
    let other = dir.join("other.git");
    run(&fx.repo, &["clone", "--bare", ".", other.to_str().unwrap()]);
    let first = fx.worktrees.fetch_remotes().await;
    let env = BTreeMap::from([
        ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        ("GIT_CONFIG_KEY_0".to_owned(), format!("url.{}.insteadOf", other.display())),
        ("GIT_CONFIG_VALUE_0".to_owned(), dir.join("origin.git").display().to_string()),
    ]);
    let second = fx.worktrees.fetch_remotes_with(Some(&env), &mut HashSet::new()).await;
    assert_eq!(run(&w, &["rev-parse", "origin/ants/dev-a/a"]).trim(), head(&w));
    let evidence = Evidence { fetched: &first, task: None, checks: None };
    assert!(matches!(fx.worktrees.verify(&thread("a"), &evidence).await, Verdict::Kept(_)));
    let evidence = Evidence { fetched: &second, task: None, checks: None };
    assert!(matches!(fx.worktrees.verify(&thread("a"), &evidence).await, Verdict::Safe(_)));
}

#[tokio::test]
async fn only_the_remotes_fetched_count_when_another_fails() {
    let Some(fx) = fixture("verify-two-remotes", true).await else { return };
    let backup = add_remote(&fx.repo, "backup");
    let w = fx.checkout("a").await;
    commit(&w, "work");
    run(&w, &["push", "--quiet", "backup", "ants/dev-a/a"]);
    fx.safe("a").await;
    std::fs::remove_dir_all(&backup).unwrap();
    assert_eq!(fx.kept("a").await, "1 commit on branch ants/dev-a/a not on a remote");
    let fetched = fx.worktrees.fetch_remotes().await;
    assert_eq!(fetched.remotes(), ["origin"]);
}

#[tokio::test]
async fn a_remote_that_cannot_be_fetched_does_not_keep_what_another_remote_holds() {
    let Some(fx) = fixture("verify-one-unreachable", true).await else { return };
    let backup = add_remote(&fx.repo, "backup");
    let w = fx.checkout("a").await;
    commit(&w, "work");
    run(&w, &["push", "--quiet", "origin", "ants/dev-a/a"]);
    fx.checkout("b").await;
    std::fs::remove_dir_all(&backup).unwrap();
    fx.safe("a").await;
    fx.safe("b").await;
}

#[tokio::test]
async fn a_squash_merged_pull_request_includes_the_commits_made_before_its_head_but_not_after() {
    let Some(fx) = fixture("verify-squash", true).await else { return };
    std::fs::remove_dir_all(add_remote(&fx.repo, "backup")).unwrap();
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let pr_head = head(&w);
    run(&fx.repo, &["merge", "--squash", "--quiet", "ants/dev-a/a"]);
    commit(&fx.repo, "squashed");
    let squash = head(&fx.repo);
    let lacks = fx.kept("a").await;
    assert_eq!(lacks, "1 commit on branch ants/dev-a/a not on a remote", "squashed, not pushed");

    let recorded = |merge: &str| task(vec![pull(PR, Some(merged(&pr_head, merge)))]);
    let why = fx.check("a", Some(&recorded(&squash)), None).await;
    let Verdict::Kept(why) = why else { panic!("the merge commit is on no remote yet") };
    assert!(why.contains("the merge commit of PR #7 is on no fetched remote"), "{why}");

    run(&fx.repo, &["push", "--quiet", "origin", "main"]);
    assert!(matches!(fx.check("a", Some(&recorded(&squash)), None).await, Verdict::Safe(_)));

    commit(&w, "after the merge");
    let Verdict::Kept(why) = fx.check("a", Some(&recorded(&squash)), None).await else { panic!("a later commit") };
    assert_eq!(
        why,
        "2 commits on branch ants/dev-a/a not on a remote; branch ants/dev-a/a holds commits PR #7 did not merge"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_promised_head_keeps_the_worktree_without_contacting_the_remote() {
    let Some(fx) = fixture("verify-promisor", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "unpublished");
    let fetched = fx.worktrees.fetch_remotes().await;
    let missing = "0123456789abcdef0123456789abcdef01234567";
    let task = task(vec![pull(PR, Some(merged(missing, &head(&fx.repo))))]);
    let root = fx.repo.parent().unwrap();
    run(&fx.repo, &["config", "remote.origin.promisor", "true"]);
    for (key, marker, prefix) in [
        ("remote.origin.uploadpack", "transport", ""),
        ("credential.helper", "desktop", "!"),
        ("core.askPass", "askpass", ""),
    ] {
        let stop = format!("{prefix}touch '{}' && exit 1", root.join(marker).display());
        run(&fx.repo, &["config", key, &stop]);
    }
    let evidence = Evidence { fetched: &fetched, task: Some(&task), checks: None };
    let verdict = fx.worktrees.verify(&thread("a"), &evidence).await;
    assert!(matches!(&verdict, Verdict::Kept(why) if why.contains("head commit")), "{verdict:?}");
    assert!(w.exists());
    for marker in ["transport", "desktop", "askpass"] {
        assert!(!root.join(marker).exists(), "unexpected {marker}");
    }
}

#[tokio::test]
async fn a_pull_request_of_another_repository_or_unknown_head_includes_nothing() {
    let Some(fx) = fixture("verify-foreign", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let (pr_head, other) = (head(&w), "0123456789abcdef0123456789abcdef01234567");
    let on_main = head(&fx.repo);
    let fx = &fx;
    let check = |merged: MergedPull| {
        let task = task(vec![pull(PR, Some(merged))]);
        async move { fx.check("a", Some(&task), None).await }
    };
    let why = check(merged(other, &on_main)).await;
    assert!(matches!(&why, Verdict::Kept(why) if why.contains("the head commit of PR #7 is not in this repository")));
    let why = check(merged(&pr_head, other)).await;
    assert!(matches!(&why, Verdict::Kept(why) if why.contains("the merge commit of PR #7 is on no fetched remote")));
    let no_head = MergedPull { head: None, merge: Some(on_main.clone()) };
    let why = check(no_head).await;
    assert!(matches!(&why, Verdict::Kept(why) if why.contains("PR #7 is not known to have merged")), "{why:?}");
    let own = task(vec![Link::Branch { name: "ants/dev-a/a".to_owned() }]);
    let Verdict::Kept(why) = fx.check("a", Some(&own), None).await else { panic!("no pull request") };
    assert_eq!(why, "1 commit on branch ants/dev-a/a not on a remote");
}

#[tokio::test]
async fn a_merge_the_task_does_not_record_is_asked_of_the_trail_and_kept_when_it_cannot_say() {
    let Some(fx) = fixture("verify-trail", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let pr_head = head(&w);
    run(&fx.repo, &["merge", "--squash", "--quiet", "ants/dev-a/a"]);
    commit(&fx.repo, "squashed");
    run(&fx.repo, &["push", "--quiet", "origin", "main"]);
    let squash = head(&fx.repo);
    let task = task(vec![pull(PR, None)]);
    let kept = async |checks: Option<&PrChecks>| match fx.check("a", Some(&task), checks).await {
        Verdict::Kept(why) => why,
        Verdict::Safe(_) => panic!("safe to remove"),
    };
    let lacks = "1 commit on branch ants/dev-a/a not on a remote";

    assert_eq!(kept(None).await, format!("{lacks}; PR #7 is not known to have merged"));
    let none = PrChecks::default();
    assert_eq!(
        kept(Some(&none)).await,
        format!("{lacks}; PR #7 is not known to have merged: this daemon runs no trails")
    );

    let (unsaved, checks) = Pulls::checks(Err("no trail is saved as pr-blocked".to_owned()), false);
    assert_eq!(
        kept(Some(&checks)).await,
        format!("{lacks}; PR #7 is not known to have merged: no trail pr-blocked saved")
    );
    assert_eq!(unsaved.asked.load(Ordering::SeqCst), 1);

    let (_, checks) = Pulls::checks(Err("the server answered 500".to_owned()), true);
    let why = kept(Some(&checks)).await;
    assert!(why.contains("checking PR #7 failed: trail pr-blocked failed: the server answered 500"), "{why}");

    let (_, checks) = Pulls::checks(Ok(found("merged", None, &squash)), true);
    let why = kept(Some(&checks)).await;
    assert_eq!(why, format!("{lacks}; PR #7 merged, but trail pr-blocked did not report its head commit"));

    let (_, checks) = Pulls::checks(Ok(found("open", Some(&pr_head), &squash)), true);
    assert_eq!(kept(Some(&checks)).await, format!("{lacks}; PR #7 is open"));
    let (_, checks) = Pulls::checks(Ok(found("closed", Some(&pr_head), &squash)), true);
    assert_eq!(kept(Some(&checks)).await, format!("{lacks}; PR #7 closed without merging"));
    assert_eq!(fx.worktrees.state().snapshot().merged_prs.len(), 0, "nothing noted yet");

    let (pulls, checks) = Pulls::checks(Ok(found("merged", Some(&pr_head), &squash)), true);
    assert!(matches!(fx.check("a", Some(&task), Some(&checks)).await, Verdict::Safe(_)));
    assert_eq!(pulls.asked.load(Ordering::SeqCst), 1);
    let noted = fx.worktrees.state().merged_pr(PR).unwrap();
    assert_eq!(noted, MergedPr { head: Some(pr_head.clone()), merge: Some(squash.clone()) });
    assert!(matches!(fx.check("a", Some(&task), None).await, Verdict::Safe(_)), "a merged one is not asked again");
    assert_eq!(pulls.asked.load(Ordering::SeqCst), 1);

    commit(&w, "after the merge");
    let Verdict::Kept(why) = fx.check("a", Some(&task), None).await else { panic!("a later commit") };
    assert!(why.contains("holds commits PR #7 did not merge"), "{why}");
}

#[tokio::test]
async fn a_pull_request_of_the_colony_s_forge_is_proved_by_what_the_task_records_alone() {
    let Some(fx) = fixture("verify-bus", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let url = "https://anthub.example/ants/ants#7";
    let (pulls, checks) = Pulls::checks(Ok(found("merged", Some(&head(&w)), &head(&w))), true);
    let unrecorded = task(vec![pull(url, None)]);
    let Verdict::Kept(why) = fx.check("a", Some(&unrecorded), Some(&checks)).await else { panic!("not recorded") };
    assert!(why.contains("the merge of PR #7 on the colony's forge is not recorded on the task"), "{why}");
    assert_eq!(pulls.asked.load(Ordering::SeqCst), 0, "no trail checks it");
    let headless = task(vec![pull(url, Some(MergedPull { head: None, merge: Some(head(&fx.repo)) }))]);
    let Verdict::Kept(why) = fx.check("a", Some(&headless), Some(&checks)).await else { panic!("no head") };
    assert!(why.contains("the merge of PR #7 on the colony's forge told no head commit"), "{why}");
    // As the keeper records it once the pull request lands, a page linked before the forge announced itself too.
    let landed = task(vec![pull(url, Some(merged(&head(&w), &head(&fx.repo))))]);
    assert!(matches!(fx.check("a", Some(&landed), Some(&checks)).await, Verdict::Safe(_)));
    assert_eq!(pulls.asked.load(Ordering::SeqCst), 0, "no trail checks it");
}

#[tokio::test]
async fn a_worktree_whose_making_was_cut_short_is_safe_and_a_directory_that_is_no_worktree_is_kept() {
    let Some(fx) = fixture("verify-cut-short", true).await else { return };
    let w = fx.checkout("a").await;
    let text = std::fs::read_to_string(w.join(".git")).unwrap();
    let admin = PathBuf::from(text.strip_prefix("gitdir:").unwrap().trim());
    std::fs::remove_file(w.join(".git")).unwrap();
    assert_eq!(fx.kept("a").await, "not a registered git worktree", "no .git, and not locked as made");
    std::fs::write(admin.join("locked"), "initializing\n").unwrap();
    let verified = fx.safe("a").await;
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert!(!w.exists() && !admin.exists(), "its directory and registration go");
    assert!(fx.worktrees.state().snapshot().removed.is_empty(), "no worktree of the thread was removed");
    assert!(!fx.branches().contains(&"ants/dev-a/a".to_owned()), "a branch with no commit goes");

    std::fs::create_dir_all(fx.home.join("worktrees/b/sub")).unwrap();
    assert_eq!(fx.kept("b").await, "not a registered git worktree");
    std::fs::create_dir_all(fx.home.join("worktrees/c/.git")).unwrap();
    assert_eq!(fx.kept("c").await, "not a registered git worktree", "a clone is no worktree");
    assert_eq!(fx.kept("missing").await, "not a registered git worktree");
}

#[tokio::test]
async fn a_cut_short_worktree_keeps_the_commits_its_branch_holds() {
    let Some(fx) = fixture("verify-cut-short-branch", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    let text = std::fs::read_to_string(w.join(".git")).unwrap();
    let admin = PathBuf::from(text.strip_prefix("gitdir:").unwrap().trim());
    std::fs::remove_file(w.join(".git")).unwrap();
    std::fs::write(admin.join("locked"), "initializing\n").unwrap();
    assert_eq!(fx.kept("a").await, "1 commit on branch ants/dev-a/a not on a remote");
}

#[tokio::test]
async fn removing_a_safe_worktree_deletes_it_and_its_branch_and_notes_the_branch_it_was_on() {
    let Some(fx) = fixture("verify-remove", true).await else { return };
    let w = fx.checkout("a").await;
    run(&w, &["switch", "--quiet", "-c", "fix/custom"]);
    commit(&w, "on custom");
    run(&w, &["push", "--quiet", "origin", "fix/custom"]);
    let verified = fx.safe("a").await;
    std::fs::create_dir_all(w.join("target")).unwrap();
    std::fs::write(w.join("target/out"), "x").unwrap();
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert!(!w.exists());
    assert_eq!(fx.branches(), ["fix/custom", "main"], "the thread's own branch goes, a custom one stays");
    assert_eq!(run(&fx.repo, &["worktree", "list", "--porcelain"]).matches("worktree ").count(), 1);
    let removed = fx.worktrees.state().snapshot().removed;
    let noted = &removed[&thread("a")];
    assert_eq!((noted.branch.as_str(), noted.detached), ("fix/custom", false));
    fx.worktrees.state().save().await.unwrap();
    assert_eq!(
        crate::worktrees::state::State::load(&fx.home).removed[&thread("a")].branch,
        "fix/custom",
        "saved with the removal"
    );

    let w = fx.checkout("b").await;
    run(&w, &["switch", "--quiet", "--detach"]);
    let verified = fx.safe("b").await;
    assert_eq!(fx.remove("b", &verified).await, Outcome::Removed);
    let removed = fx.worktrees.state().snapshot().removed;
    assert_eq!((removed[&thread("b")].branch.as_str(), removed[&thread("b")].detached), ("ants/dev-a/b", true));
    assert_eq!(fx.branches(), ["fix/custom", "main"]);
}

#[tokio::test]
async fn verified_removal_keeps_a_branch_checked_out_in_another_worktree_but_deletes_an_unclaimed_own_branch() {
    let Some(fx) = fixture("verify-remove-linked", true).await else { return };
    let w = fx.checkout("a").await;
    let branch = "ants/dev-a/a";
    let tip = head(&w);
    let external = fx.home.join("external");
    run(&fx.repo, &["worktree", "add", "--quiet", "--force", external.to_str().unwrap(), branch]);
    std::fs::write(external.join("unsaved"), "external work").unwrap();
    run(&w, &["switch", "--quiet", "-c", "fix/custom"]);
    let verified = fx.safe("a").await;
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert!(!w.exists());
    assert!(fx.branches().contains(&branch.to_owned()));
    assert_eq!(run(&fx.repo, &["rev-parse", &format!("refs/heads/{branch}")]).trim(), tip);
    assert_eq!(run(&external, &["symbolic-ref", "HEAD"]).trim(), format!("refs/heads/{branch}"));
    assert_eq!(head(&external), tip);
    assert_eq!(std::fs::read_to_string(external.join("unsaved")).unwrap(), "external work");
    assert!(fx.branches().contains(&"fix/custom".to_owned()), "the branch the removed checkout was on stays");

    let unclaimed = fx.checkout("b").await;
    let verified = fx.safe("b").await;
    assert_eq!(fx.remove("b", &verified).await, Outcome::Removed);
    assert!(!unclaimed.exists());
    assert!(!fx.branches().contains(&"ants/dev-a/b".to_owned()), "an unclaimed own branch goes");
}

#[cfg(unix)]
#[tokio::test]
async fn verified_removal_does_not_wait_on_an_unrelated_registration_gitdir_fifo() {
    let Some(fx) = fixture("verify-remove-fifo", true).await else { return };
    let w = fx.checkout("a").await;
    let verified = fx.safe("a").await;
    let stuck = fx.repo.join(".git/worktrees/stuck");
    std::fs::create_dir_all(&stuck).unwrap();
    std::fs::write(stuck.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    assert!(Command::new("mkfifo").arg(stuck.join("gitdir")).status().unwrap().success());
    let result = tokio::time::timeout(Duration::from_secs(15), fx.remove("a", &verified)).await;
    assert!(matches!(result, Ok(Outcome::Removed)), "{result:?}");
    assert!(!w.exists());
    assert!(!fx.branches().contains(&"ants/dev-a/a".to_owned()));
    assert!(stuck.join("gitdir").exists(), "an unrelated registration stays");
}

#[tokio::test]
async fn work_that_came_since_the_check_keeps_the_worktree() {
    let Some(fx) = fixture("verify-since", true).await else { return };
    let w = fx.checkout("a").await;
    let verified = fx.safe("a").await;

    std::fs::write(w.join("notes.txt"), "mine").unwrap();
    assert_eq!(fx.remove("a", &verified).await, Outcome::Kept("1 uncommitted change (1 untracked)".to_owned()));
    std::fs::remove_file(w.join("notes.txt")).unwrap();

    commit(&w, "new commit");
    let changed = Outcome::Kept("its commits changed since they were checked".to_owned());
    assert_eq!(fx.remove("a", &verified).await, changed);

    run(&w, &["reset", "--quiet", "--hard", "HEAD~1"]);
    let stopped = fx
        .worktrees
        .remove_verified(&thread("a"), &verified, async |_: &ThreadId| false, async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(stopped, Outcome::Kept("work began on the thread".to_owned()));
    assert!(w.join(".git").exists());
    let admin = std::fs::read_to_string(w.join(".git")).unwrap();
    let admin = PathBuf::from(admin.strip_prefix("gitdir:").unwrap().trim());
    std::fs::write(admin.join("locked"), "locked since\n").unwrap();
    assert_eq!(fx.remove("a", &verified).await, Outcome::Kept("worktree is locked".to_owned()));
    std::fs::remove_file(admin.join("locked")).unwrap();
    assert!(fx.worktrees.state().snapshot().removed.is_empty(), "nothing removed, nothing noted");
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed, "as checked again");
}

#[test]
fn the_changes_git_status_lists_are_counted() {
    assert!(Changes::of("").is_none());
    let status = "1 .M N... 100644 100644 100644 a b sub/file\0? notes.txt\0? other\0";
    assert_eq!(Changes::of(status).unwrap().to_string(), "3 uncommitted changes (2 untracked)");
    let renamed = "2 R. N... 100644 100644 100644 a b R100 sub/moved\0sub/file\0u UU N... 1 2 3 4 a b c sub/x\0";
    assert_eq!(Changes::of(renamed).unwrap().to_string(), "2 uncommitted changes");
    assert_eq!(Changes::of("? one\0").unwrap().to_string(), "1 uncommitted change (1 untracked)");
}

fn lose_registration(path: &Path) {
    let text = std::fs::read_to_string(path.join(".git")).unwrap();
    std::fs::remove_dir_all(text.strip_prefix("gitdir:").unwrap().trim()).unwrap();
}

#[tokio::test]
async fn a_pruned_checkout_is_compared_to_the_thread_branch_again_before_removal() {
    let Some(fx) = fixture("verify-pruned", true).await else { return };
    let w = fx.checkout("a").await;
    let registered = fx.safe("a").await;
    lose_registration(&w);
    assert!(matches!(fx.remove("a", &registered).await, Outcome::Kept(_)));
    let verified = fx.safe("a").await;
    std::fs::write(w.join("late"), "work").unwrap();
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(_)));
    assert_eq!(std::fs::read_to_string(w.join("late")).unwrap(), "work");
    std::fs::remove_file(w.join("late")).unwrap();
    std::fs::write(w.join(".gitignore"), "edited").unwrap();
    assert_eq!(fx.kept("a").await, "unregistered checkout: uncommitted changes");
    std::fs::write(w.join(".gitignore"), "target/\n").unwrap();
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert!(!w.exists());
    assert!(run(&fx.repo, &["status", "--porcelain"]).is_empty());
}

#[tokio::test]
async fn a_pruned_checkout_needs_a_known_and_pushed_thread_branch() {
    let Some(fx) = fixture("verify-pruned-tip", true).await else { return };
    let w = fx.checkout("a").await;
    commit(&w, "work");
    lose_registration(&w);
    assert_eq!(fx.kept("a").await, "1 commit on branch ants/dev-a/a not on a remote");
    run(&fx.repo, &["push", "--quiet", "origin", "ants/dev-a/a"]);
    fx.safe("a").await;
    run(&fx.repo, &["branch", "-D", "ants/dev-a/a"]);
    assert_eq!(fx.kept("a").await, "missing worktree registration and thread branch");
}

#[tokio::test]
async fn a_pruned_checkout_keeps_edits_ignored_on_the_thread_branch() {
    let Some(fx) = fixture("verify-pruned-custom", true).await else { return };
    for name in ["custom", "detached"] {
        let w = fx.checkout(name).await;
        if name == "custom" {
            run(&w, &["switch", "-c", "side"]);
        } else {
            run(&w, &["switch", "--detach"]);
        }
        std::fs::create_dir(w.join("target")).unwrap();
        let file = w.join("target/source.txt");
        std::fs::write(&file, "tracked").unwrap();
        run(&w, &["add", "-f", "target/source.txt"]);
        commit(&w, "tracked even though ignored on main");
        std::fs::write(&file, "edited").unwrap();
        lose_registration(&w);
        assert!(fx.kept(name).await.contains("extra or missing files"));
        assert_eq!(std::fs::read_to_string(file).unwrap(), "edited");
    }
}

#[tokio::test]
async fn a_pruned_checkout_rechecks_other_registrations_before_removal() {
    let Some(fx) = fixture("verify-pruned-lock", true).await else { return };
    let w = fx.checkout("a").await;
    let text = std::fs::read_to_string(w.join(".git")).unwrap();
    let admin = PathBuf::from(text.strip_prefix("gitdir:").unwrap().trim());
    let saved = fx.home.join("saved");
    std::fs::rename(&admin, &saved).unwrap();
    let verified = fx.safe("a").await;
    let other = admin.with_file_name("a1");
    std::fs::rename(saved, &other).unwrap();
    std::fs::write(other.join("locked"), "keep").unwrap();
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(_)));
    assert!(fx.kept("a").await.contains("another registration"));
    assert!(w.exists() && other.join("locked").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_pruned_checkout_keeps_unreadable_directories() {
    use std::os::unix::fs::PermissionsExt as _;
    let Some(fx) = fixture("verify-pruned-permission", true).await else { return };
    let w = fx.checkout("a").await;
    lose_registration(&w);
    let private = w.join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::write(private.join("notes"), "work").unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o000)).unwrap();
    let verdict = fx.verdict("a").await;
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(verdict, Verdict::Kept(_)));
    assert_eq!(std::fs::read_to_string(private.join("notes")).unwrap(), "work");
}

#[tokio::test]
async fn a_pruned_checkout_leaves_the_main_index_intact() {
    let Some(fx) = fixture("verify-pruned-index", true).await else { return };
    let w = fx.checkout("a").await;
    lose_registration(&w);
    std::fs::write(fx.repo.join("sub/file"), "only staged").unwrap();
    run(&fx.repo, &["add", "sub/file"]);
    std::fs::write(fx.repo.join("sub/file"), "one").unwrap();
    let index = fx.repo.join(".git/index");
    let before = std::fs::read(&index).unwrap();
    let verified = fx.safe("a").await;
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    assert_eq!(std::fs::read(index).unwrap(), before);
}

#[tokio::test]
async fn a_pruned_checkout_keeps_a_branch_reused_after_verification() {
    let Some(fx) = fixture("verify-pruned-reused", true).await else { return };
    lose_registration(&fx.checkout("a").await);
    let verified = fx.safe("a").await;
    let live = fx.home.join("live");
    run(&fx.repo, &["worktree", "add", "--lock", live.to_str().unwrap(), "ants/dev-a/a"]);
    let before = head(&live);
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(_)));
    assert!(fx.kept("a").await.contains("another checkout uses"));
    assert!(fx.home.join("worktrees/a").exists());
    assert_eq!(head(&live), before);
    assert!(run(&live, &["status", "--porcelain"]).is_empty());
}

#[tokio::test]
async fn deletion_refuses_a_branch_advanced_during_comparison() {
    let Some(fx) = fixture("verify-pruned-advanced", true).await else { return };
    let w = fx.checkout("a").await;
    let before = head(&w);
    commit(&w, "late work");
    let after = head(&w);
    lose_registration(&w);
    assert!(fx.worktrees.delete_branch_at("ants/dev-a/a", Some(&before)).await.is_err());
    assert_eq!(run(&fx.repo, &["rev-parse", "ants/dev-a/a"]).trim(), after);
}

#[tokio::test]
async fn unrelated_offline_registrations_survive_pruned_checkout_removal() {
    let Some(fx) = fixture("verify-pruned-offline", true).await else { return };
    lose_registration(&fx.checkout("a").await);
    for name in ["locked", "offline"] {
        let w = fx.checkout(name).await;
        if name == "locked" {
            run(&fx.repo, &["worktree", "lock", w.to_str().unwrap()]);
        }
        std::fs::rename(w, fx.home.join(name)).unwrap();
    }
    let verified = fx.safe("a").await;
    assert_eq!(fx.remove("a", &verified).await, Outcome::Removed);
    let admins = fx.repo.join(".git/worktrees");
    assert!(admins.join("locked/locked").exists() && admins.join("offline/gitdir").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_pruned_checkout_never_waits_for_a_writer_to_a_registration_fifo() {
    let Some(fx) = fixture("verify-pruned-fifo", true).await else { return };
    lose_registration(&fx.checkout("a").await);
    let verified = fx.safe("a").await;
    let stuck = fx.repo.join(".git/worktrees/stuck");
    std::fs::create_dir_all(&stuck).unwrap();
    assert!(Command::new("mkfifo").arg(stuck.join("gitdir")).status().unwrap().success());
    std::fs::write(stuck.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), fx.remove("a", &verified)).await;
    assert!(matches!(result.unwrap(), Outcome::Kept(why) if why.contains("not a regular registration file")));
    assert!(fx.home.join("worktrees/a").exists());
}

#[tokio::test]
async fn a_pruned_checkout_keeps_the_branch_of_a_rebase_in_another_worktree() {
    for backend in ["--merge", "--apply"] {
        let Some(fx) = fixture(&format!("verify-pruned-rebase{backend}"), true).await else { return };
        let w = fx.checkout("a").await;
        let branch = "ants/dev-a/a";
        std::fs::write(w.join("sub/file"), "thread").unwrap();
        commit(&w, "thread");
        run(&w, &["push", "--quiet", "origin", branch]);
        let tip = head(&w);
        lose_registration(&w);
        let verified = fx.safe("a").await;

        std::fs::write(fx.repo.join("sub/file"), "main").unwrap();
        commit(&fx.repo, "main");
        let live = fx.home.join("live");
        run(&fx.repo, &["worktree", "add", "--lock", live.to_str().unwrap(), branch]);
        stops(&live, &["rebase", backend, "main"]);
        assert_eq!(run(&live, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(), "HEAD");
        assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(why) if why.contains("rebase uses")));
        assert!(w.exists());
        assert_eq!(run(&fx.repo, &["rev-parse", branch]).trim(), tip);
        run(&live, &["rebase", "--abort"]);
        assert_eq!(head(&live), tip);
        assert_eq!(run(&live, &["branch", "--show-current"]).trim(), branch);
    }
}

#[tokio::test]
async fn a_pruned_checkout_keeps_the_branch_of_a_bisect_in_the_main_worktree() {
    let Some(fx) = fixture("verify-pruned-bisect", true).await else { return };
    let branch = "ants/dev-a/a";
    let w = fx.checkout("a").await;
    let base = head(&w);
    commit(&w, "first");
    commit(&w, "second");
    run(&w, &["push", "--quiet", "origin", branch]);
    let tip = head(&w);
    lose_registration(&w);
    let verified = fx.safe("a").await;

    run(&fx.repo, &["switch", branch]);
    run(&fx.repo, &["bisect", "start", "HEAD", &base]);
    assert_ne!(head(&fx.repo), tip);
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(why) if why.contains("bisect uses")));
    assert!(w.exists());
    assert_eq!(run(&fx.repo, &["rev-parse", branch]).trim(), tip);
    run(&fx.repo, &["bisect", "reset"]);
    assert_eq!(head(&fx.repo), tip);
    assert_eq!(run(&fx.repo, &["branch", "--show-current"]).trim(), branch);
}

#[tokio::test]
async fn missing_operation_metadata_keeps_a_pruned_checkout() {
    let Some(fx) = fixture("verify-pruned-ambiguous", true).await else { return };
    let w = fx.checkout("a").await;
    lose_registration(&w);
    let verified = fx.safe("a").await;
    let rebase = fx.repo.join(".git/rebase-merge");
    std::fs::create_dir(&rebase).unwrap();
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(_)));
    std::fs::remove_dir(rebase).unwrap();
    std::fs::write(fx.repo.join(".git/BISECT_LOG"), "incomplete").unwrap();
    assert!(matches!(fx.remove("a", &verified).await, Outcome::Kept(_)));
    assert!(w.exists());
}
