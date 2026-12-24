//! Cleaning a retired ant's worktrees: those with nothing to lose go, the others stay named with why, in the outcome and
//! the state file, and an ant not known to have stopped loses none.

use std::path::PathBuf;

use ants_proto::{Link, MergedPull, Task, TaskDraft};
use ants_test_support::user;

use super::*;
use crate::test_support::{commit, repo, run};
use crate::worktrees::state::Kind;

async fn clean_home(ant: &UserId, home: &Path, tasks: &Tasks, env: Option<&BTreeMap<String, String>>) -> Cleaned {
    super::clean_home_scanning(ant, home, tasks, env, |path| {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return processes::in_worktree(path, &[]);
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = path;
            Ok(None)
        }
    })
    .await
}

fn ant() -> UserId {
    "dev-a".parse().unwrap()
}

fn thread(name: &str) -> ThreadId {
    name.parse().unwrap()
}

/// A repository with a pushed `main` on a bare `origin`, and the worktrees of `dev-a` of it under a home beside it.
async fn fixture(name: &str, threads: &[&str]) -> Option<(PathBuf, PathBuf, Worktrees)> {
    let repo = repo(name)?;
    std::fs::write(repo.join(".gitignore"), "target/\n").unwrap();
    run(&repo, &["add", ".gitignore"]);
    commit(&repo, "ignore target");
    let bare = repo.parent().unwrap().join("origin.git");
    run(&repo, &["init", "--quiet", "--bare", "--initial-branch=main", bare.to_str().unwrap()]);
    run(&repo, &["remote", "add", "origin", bare.to_str().unwrap()]);
    run(&repo, &["push", "--quiet", "origin", "main"]);
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&ant(), &repo, &home).await.unwrap();
    for name in threads {
        worktrees.checkout(&thread(name)).await.unwrap();
    }
    Some((repo, home, worktrees))
}

fn task_with(links: Vec<Link>) -> Task {
    let mut draft = TaskDraft::new("Ship it", 2);
    draft.links = links;
    draft.task("ants-vd4.7".parse().unwrap(), &user("dev-a"), chrono::Utc::now()).unwrap()
}

#[tokio::test]
async fn retirement_uses_the_saved_owner_environment_or_keeps_the_worktree() {
    let Some((repo, home, _)) = fixture("retire-owner", &["a"]).await else { return };
    let kept = clean_home(&ant(), &home, &Tasks::new(), None).await;
    assert_eq!((kept.removed, kept.kept.len()), (0, 1));
    let origin = run(&repo, &["remote", "get-url", "origin"]);
    run(&repo, &["remote", "set-url", "origin", "owner-only"]);
    let env = BTreeMap::from([
        ("GIT_CONFIG_COUNT".into(), "1".into()),
        ("GIT_CONFIG_KEY_0".into(), format!("url.{}.insteadOf", origin.trim())),
        ("GIT_CONFIG_VALUE_0".into(), "owner-only".into()),
    ]);
    let cleaned = clean_home(&ant(), &home, &Tasks::new(), Some(&env)).await;
    assert_eq!(cleaned.removed, 1, "{cleaned:?}");
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn clean_worktrees_go_and_those_with_work_to_lose_stay_named_with_why() {
    let Some((repo, home, _)) = fixture("worktrees-retire-clean", &["a", "b", "c", "d"]).await else { return };
    let tree = |name: &str| home.join("worktrees").join(name);
    std::fs::write(tree("b").join("sub/file"), "edited").unwrap();
    std::fs::write(tree("c").join("sub/file"), "committed").unwrap();
    commit(&tree("c"), "work of c");
    std::fs::create_dir_all(tree("d").join("target")).unwrap();
    std::fs::write(tree("d").join("target/out"), vec![0u8; 8192]).unwrap();
    let tasks = Tasks::from([(thread("c"), task_with(Vec::new()))]);
    let cleaned = clean_home(&ant(), &home, &tasks, Some(&Default::default())).await;
    assert_eq!(cleaned.removed, 2, "{cleaned:?}");
    let kept: Vec<(String, Option<String>, &str)> =
        cleaned.kept.iter().map(|k| (k.thread.to_string(), k.task.as_ref().map(ToString::to_string), "")).collect();
    assert_eq!(kept, [("b".to_owned(), None, ""), ("c".to_owned(), Some("ants-vd4.7".to_owned()), "")], "{cleaned:?}");
    assert!(cleaned.kept[0].why.contains("1 uncommitted change"), "{}", cleaned.kept[0].why);
    assert!(cleaned.kept[1].why.contains("1 commit on branch ants/dev-a/c not on a remote"), "{}", cleaned.kept[1].why);
    assert_eq!(cleaned.kept[0].path, tree("b").display().to_string());
    assert!(cleaned.kept[0].size_bytes.is_some_and(|bytes| bytes > 0));
    assert!(!tree("a").exists() && !tree("d").exists() && tree("b").exists() && tree("c").exists());
    let branches = run(&repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.lines().collect::<Vec<_>>(), ["ants/dev-a/b", "ants/dev-a/c"], "the branch with commits stays");
    assert_eq!(std::fs::read_to_string(tree("b").join("sub/file")).unwrap(), "edited");

    let state = State::read(&home).unwrap().unwrap();
    assert_eq!(state.worktrees.keys().cloned().collect::<Vec<_>>(), [thread("b"), thread("c")]);
    let b = &state.worktrees[&thread("b")];
    assert_eq!((b.state, b.why.as_deref()), (Some(Kind::KeptUnsaved), Some(cleaned.kept[0].why.as_str())));
    assert!(b.size_bytes.is_some());
    assert_eq!(state.worktrees[&thread("c")].task.as_ref().map(ToString::to_string).as_deref(), Some("ants-vd4.7"));
    assert_eq!(state.removed.keys().cloned().collect::<Vec<_>>(), [thread("a"), thread("d")]);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn retirement_keeps_a_checkout_with_a_detached_process_until_it_ends() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    let Some((repo, home, _)) = fixture("worktrees-retire-process", &["a"]).await else { return };
    let path = home.join("worktrees/a");
    let mut process = Command::new("sh")
        .args(["-c", "printf 'ready\\n'; read -r line"])
        .current_dir(path.join("sub"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(process.stdout.take().unwrap());
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    assert_eq!(line, "ready\n");
    let mut input = process.stdin.take().unwrap();
    let kept = clean_home(&ant(), &home, &Tasks::new(), Some(&Default::default())).await;
    assert_eq!(kept.removed, 0);
    assert!(kept.kept[0].why.contains("is working in the checkout"), "{kept:?}");
    assert!(path.exists());
    let state = State::read(&home).unwrap().unwrap();
    assert!(state.worktrees[&thread("a")].why.as_ref().unwrap().contains("is working in the checkout"));
    input.write_all(b"done\n").unwrap();
    assert!(process.wait().unwrap().success());
    let cleaned = clean_home(&ant(), &home, &Tasks::new(), Some(&Default::default())).await;
    assert_eq!(cleaned.removed, 1, "{cleaned:?}");
    assert!(!path.exists());
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_commits_of_a_merged_pull_request_the_task_records_are_not_lost() {
    let Some((_, home, worktrees)) = fixture("worktrees-retire-merged", &["a"]).await else { return };
    let tree = home.join("worktrees/a");
    std::fs::write(tree.join("sub/file"), "squashed").unwrap();
    commit(&tree, "work of a");
    let head = run(&tree, &["rev-parse", "HEAD"]).trim().to_owned();
    let url = "https://github.com/o/r/pull/7";
    let merged = MergedPull { head: Some(head), merge: None };
    let link = Link::PullRequest { url: url.to_owned(), number: Some(7), merged: Some(merged) };
    let unproven = clean_home(&ant(), &home, &Tasks::new(), Some(&Default::default())).await;
    assert_eq!((unproven.removed, unproven.kept.len()), (0, 1), "no pull request, a commit on no remote");
    let kept =
        clean_home(&ant(), &home, &Tasks::from([(thread("a"), task_with(vec![link]))]), Some(&Default::default()))
            .await;
    assert_eq!((kept.removed, kept.kept.len()), (1, 0), "{kept:?}");
    assert!(!tree.exists());
    drop(worktrees);
}

#[tokio::test]
async fn an_ant_not_known_to_have_stopped_loses_no_worktree() {
    let Some((_, home, _)) = fixture("worktrees-retire-running", &["a", "b"]).await else { return };
    let cleaned = keep_all(&home, "ant had not finished stopping").await;
    assert_eq!(cleaned.removed, 0);
    assert_eq!(cleaned.kept.iter().map(|k| k.why.as_str()).collect::<Vec<_>>(), ["ant had not finished stopping"; 2]);
    assert!(home.join("worktrees/a/.git").is_file() && home.join("worktrees/b/.git").is_file());
    let state = State::read(&home).unwrap().unwrap();
    assert_eq!(state.worktrees.len(), 2);
    assert!(state.worktrees.values().all(|w| w.state == Some(Kind::KeptUnsaved)));
}

#[tokio::test]
async fn directories_in_no_repository_stay_and_an_ant_with_no_worktree_has_nothing_to_clean() {
    let home = ants_test_support::scratch_dir("worktrees-retire-bare").canonicalize().unwrap().join("home");
    assert_eq!(clean_home(&ant(), &home, &Tasks::new(), Some(&Default::default())).await, Cleaned::default());
    std::fs::create_dir_all(home.join("worktrees/a")).unwrap();
    let cleaned = clean_home(&ant(), &home, &Tasks::new(), Some(&Default::default())).await;
    assert_eq!(cleaned.removed, 0);
    assert_eq!(cleaned.kept.len(), 1);
    assert_eq!(cleaned.kept[0].why, "not in a git repository");
    assert!(home.join("worktrees/a").is_dir());
}

#[test]
fn the_outcome_names_the_removed_count_and_each_kept_worktree() {
    assert!(Cleaned::default().lines().is_empty());
    let kept = |thread: &str, task: Option<&str>, size: Option<u64>| Kept {
        thread: thread.parse().unwrap(),
        path: format!("/home/foo/worktrees/{thread}"),
        task: task.map(|t| t.parse().unwrap()),
        why: "2 uncommitted changes".to_owned(),
        size_bytes: size,
    };
    let cleaned = Cleaned { removed: 12, kept: vec![kept("a", Some("ants-vd4.1"), Some(1_395_864_371))] };
    assert_eq!(
        cleaned.lines(),
        [
            "Removed 12 worktrees with nothing to lose.",
            "Kept 1 worktree:",
            "  a (ants-vd4.1, 1.3 GB): 2 uncommitted changes \u{2014} /home/foo/worktrees/a",
        ]
    );
    let cleaned = Cleaned { removed: 0, kept: vec![kept("a", None, None), kept("b", None, Some(512))] };
    assert_eq!(
        cleaned.lines(),
        [
            "Removed no worktree.",
            "Kept 2 worktrees:",
            "  a: 2 uncommitted changes \u{2014} /home/foo/worktrees/a",
            "  b (512 B): 2 uncommitted changes \u{2014} /home/foo/worktrees/b",
        ]
    );
    assert_eq!(Cleaned { removed: 1, kept: Vec::new() }.lines(), ["Removed 1 worktree with nothing to lose."]);
    let json = serde_json::to_value(kept("a", None, None)).unwrap();
    assert_eq!(
        json,
        serde_json::json!({ "thread": "a", "path": "/home/foo/worktrees/a", "why": "2 uncommitted changes" })
    );
}
