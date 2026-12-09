//! The repositories on disk, worked on by the `git` binary without a worktree.

use std::{path::PathBuf, process::Stdio};

use anyhow::{Context, Result, bail};
use tokio::process::Command;

use crate::ci_config;

pub struct Git {
    pub root: PathBuf,
}

/// What merging two commits gives.
pub enum Merged {
    Tree(String),
    Conflicts(Vec<String>),
}

impl Git {
    pub fn dir(&self, repo: &str) -> PathBuf {
        self.root.join(format!("{repo}.git"))
    }

    /// `git`, deaf to the configuration of the machine and of the server's user.
    pub fn command(&self) -> Command {
        let mut git = Command::new("git");
        git.env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .kill_on_drop(true);
        for var in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PROTOCOL"] {
            git.env_remove(var);
        }
        git
    }

    fn at(&self, repo: &str, args: &[&str]) -> Command {
        let mut git = self.command();
        git.arg("--git-dir").arg(self.dir(repo)).args(args);
        git
    }

    async fn run(&self, repo: &str, args: &[&str]) -> Result<String> {
        finish(&mut self.at(repo, args), args[0]).await
    }

    pub async fn create(&self, repo: &str, branch: &str) -> Result<()> {
        let mut git = self.command();
        git.args(["init", "--quiet", "--bare", "--ref-format=reftable", "--initial-branch", branch]);
        finish(git.arg(self.dir(repo)), "init").await?;
        // Pull requests' own refs are anthub's to write.
        self.run(repo, &["config", "receive.hideRefs", "refs/pull"]).await?;
        self.run(repo, &["config", "receive.fsckObjects", "true"]).await?;
        Ok(())
    }

    /// The commit `branch` is at, if it exists.
    pub async fn branch(&self, repo: &str, branch: &str) -> Result<Option<String>> {
        let name = format!("refs/heads/{branch}");
        let found = self.at(repo, &["show-ref", "--verify", "--hash", "--", &name]).output().await?;
        Ok(found.status.success().then(|| String::from_utf8_lossy(&found.stdout).trim().to_owned()))
    }

    /// Move `name` from `old` to `new`, failing if it is elsewhere by now. No `new` deletes it.
    pub async fn move_ref(&self, repo: &str, name: &str, old: Option<&str>, new: Option<&str>) -> Result<()> {
        let mut args = vec!["update-ref"];
        match new {
            Some(new) => args.extend([name, new]),
            None => args.extend(["-d", name]),
        }
        args.extend(old);
        self.run(repo, &args).await.map(drop)
    }

    pub async fn contains(&self, repo: &str, branch: &str, sha: &str) -> Result<bool> {
        let branch = format!("refs/heads/{branch}");
        let found = self.at(repo, &["merge-base", "--is-ancestor", sha, &branch]).output().await?;
        Ok(found.status.success())
    }

    pub async fn ci_config(&self, repo: &str, sha: &str) -> Result<Result<ci_config::CiConfig>> {
        let entry = self.run(repo, &["ls-tree", sha, "--", ci_config::PATH]).await?;
        if entry.is_empty() {
            return Ok(Ok(ci_config::CiConfig::default()));
        }
        let Some((mode, object)) = entry.split_once('\t').and_then(|(info, _)| info.split_once(" blob ")) else {
            return Ok(Err(anyhow::anyhow!("{} must be a regular file", ci_config::PATH)));
        };
        if !matches!(mode, "100644" | "100755") {
            return Ok(Err(anyhow::anyhow!("{} must be a regular file", ci_config::PATH)));
        }
        let size: usize = self.run(repo, &["cat-file", "-s", object]).await?.parse()?;
        if size > ci_config::MAX_SIZE {
            return Ok(Err(anyhow::anyhow!("{} exceeds {} bytes", ci_config::PATH, ci_config::MAX_SIZE)));
        }
        let read = self.at(repo, &["cat-file", "blob", object]).output().await?;
        anyhow::ensure!(read.status.success(), "git cat-file: {}", String::from_utf8_lossy(&read.stderr));
        Ok(ci_config::CiConfig::parse(&read.stdout))
    }

    /// The changes `head` made since it left `base`.
    pub async fn diff(&self, repo: &str, base: &str, head: &str) -> Result<String> {
        self.run(repo, &["diff", "--no-ext-diff", "--no-textconv", &format!("refs/heads/{base}...{head}")]).await
    }

    pub async fn merge_tree(&self, repo: &str, base: &str, head: &str) -> Result<Merged> {
        let args = ["merge-tree", "--write-tree", "--name-only", "--no-messages", base, head];
        let merged = self.at(repo, &args).output().await?;
        let mut lines = std::str::from_utf8(&merged.stdout)?.lines().map(str::to_owned);
        match merged.status.code() {
            Some(0) => Ok(Merged::Tree(lines.next().context("merge-tree wrote no tree")?)),
            Some(1) => Ok(Merged::Conflicts(lines.skip(1).filter(|l| !l.is_empty()).collect())),
            _ => bail!("git merge-tree: {}", String::from_utf8_lossy(&merged.stderr).trim()),
        }
    }

    pub async fn commit(
        &self,
        repo: &str,
        tree: &str,
        parents: &[&str],
        author: &str,
        message: &str,
    ) -> Result<String> {
        let mut args = vec!["commit-tree", tree, "-m", message];
        for parent in parents {
            args.extend(["-p", parent]);
        }
        let mut git = self.at(repo, &args);
        git.env("GIT_AUTHOR_NAME", author)
            .env("GIT_AUTHOR_EMAIL", format!("{author}@anthub.invalid"))
            .env("GIT_COMMITTER_NAME", "anthub")
            .env("GIT_COMMITTER_EMAIL", "anthub@anthub.invalid");
        finish(&mut git, "commit-tree").await
    }
}

async fn finish(git: &mut Command, what: &str) -> Result<String> {
    let done = git.output().await.context("starting git")?;
    if !done.status.success() {
        bail!("git {what}: {}", String::from_utf8_lossy(&done.stderr).trim());
    }
    let text = String::from_utf8_lossy(&done.stdout);
    // A diff's last line may be a blank context line: only other outputs are trimmed.
    Ok(if what == "diff" { text.into_owned() } else { text.trim().to_owned() })
}
