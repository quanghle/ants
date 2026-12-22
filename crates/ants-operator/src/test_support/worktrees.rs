//! An ant's home with git worktrees in it, for the tests of retirements: a clean one, one with an uncommitted change and
//! one with a commit on no remote.

use std::path::Path;
use std::process::Command;

use ants_daemon::worktrees::Worktrees;
use ants_proto::{ThreadId, UserId};

/// The worktrees `clean`, `dirty` and `ahead` of `ant`, under `home`, in a repository in `dir`, which has no remote:
/// `dirty` holds an uncommitted change, `ahead` a commit its repository's `HEAD` lacks. False where git is missing.
pub(crate) async fn make_worktrees(dir: &Path, home: &Path, ant: &UserId) -> bool {
    if !ants_test_support::have("git") {
        return false;
    }
    let repo = dir.join(format!("repo-{ant}"));
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("file"), "one").unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "first"]);
    let worktrees = Worktrees::find(ant, &repo, home).await.unwrap();
    for thread in ["clean", "dirty", "ahead"] {
        worktrees.checkout(&thread.parse::<ThreadId>().unwrap()).await.unwrap();
    }
    std::fs::write(home.join("worktrees/dirty/file"), "edited").unwrap();
    std::fs::write(home.join("worktrees/ahead/file"), "committed").unwrap();
    git(&home.join("worktrees/ahead"), &["commit", "--quiet", "-am", "work"]);
    true
}

fn git(dir: &Path, args: &[&str]) {
    let identity = ["-c", "user.name=t", "-c", "user.email=t@t"];
    let output = Command::new("git").args(identity).args(args).current_dir(dir).output().unwrap();
    assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

/// What a retirement of `ant` leaves of the worktrees [`make_worktrees`] made: the clean one gone, the other two
/// there.
pub(crate) fn assert_only_unsaved_stay(home: &Path) {
    let tree = |thread: &str| home.join("worktrees").join(thread);
    assert!(!tree("clean").exists(), "the worktree with nothing to lose goes");
    assert!(tree("dirty").join("file").exists() && tree("ahead").join("file").exists(), "the others stay");
    assert_eq!(std::fs::read_to_string(tree("dirty").join("file")).unwrap(), "edited");
}

/// The outcome of a retire order of `dev-b` (`result`) for the worktrees of `home`: one removed, the two with work to lose
/// named, with why and where, and noted in the state file.
pub(crate) fn assert_retire_outcome(result: &serde_json::Value, home: &Path) {
    assert_eq!(result["worktrees_removed"], serde_json::json!(1), "{result}");
    let kept = result["worktrees_kept"].as_array().unwrap();
    let named: Vec<(&str, &str)> =
        kept.iter().map(|k| (k["thread"].as_str().unwrap(), k["why"].as_str().unwrap())).collect();
    let ahead = "1 commit on branch ants/dev-b/ahead (repository has no remote)";
    assert_eq!(named, [("ahead", ahead), ("dirty", "1 uncommitted change")], "{result}");
    assert_eq!(kept[1]["path"], serde_json::json!(home.join("worktrees/dirty")));
    assert_only_unsaved_stay(home);
    assert!(home.join("worktrees.json").is_file(), "what stays is noted for `ants doctor`");
}
