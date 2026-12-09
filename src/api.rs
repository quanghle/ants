//! What the server and its clients say to each other.

use serde::{Deserialize, Serialize};
use sqlx::FromRow;

pub fn now_ms() -> i64 {
    let since = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Repo {
    #[serde(skip)]
    pub id: String,
    pub name: String,
    pub owner: String,
    pub default_branch: String,
    /// How many approvals a pull request needs.
    pub approvals: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Pull {
    #[serde(skip)]
    pub id: String,
    pub number: i64,
    pub title: String,
    pub body: String,
    pub author: String,
    /// Names, separated by spaces.
    pub reviewers: String,
    pub head: String,
    pub base: String,
    pub head_sha: String,
    /// Who last pushed to it.
    pub pusher: String,
    /// `open`, `merged` or `closed`.
    pub state: String,
    pub merge_sha: String,
    pub trial_sha: String,
    pub trial_base: String,
    #[serde(skip)]
    pub trial_tree: String,
    #[serde(skip)]
    pub trial_skips: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Comment {
    pub author: String,
    pub body: String,
    /// The file and line it is about, if any.
    pub path: String,
    pub line: i64,
    /// `approve`, `changes` or none.
    pub verdict: String,
    /// The commit the verdict is on.
    pub sha: String,
    pub created_at: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PullView {
    #[serde(flatten)]
    pub pull: Pull,
    pub comments: Vec<Comment>,
    /// `queued`, `running`, `success`, `failure`, or none when nothing runs.
    pub ci: String,
    pub checks: Vec<CheckStatus>,
    pub trial_behind: i64,
    /// Why it cannot be merged yet.
    pub blockers: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NewRepo {
    pub name: String,
    pub approvals: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RepoChange {
    pub approvals: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NewPull {
    pub title: String,
    #[serde(default)]
    pub body: String,
    pub head: String,
    #[serde(default)]
    pub reviewers: Vec<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NewComment {
    pub body: String,
    pub path: String,
    pub line: i64,
    pub verdict: String,
    pub sha: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Merge {
    #[serde(default)]
    pub squash: bool,
}

/// A CI job, as a runner claims it.
#[derive(Debug, Serialize, Deserialize, FromRow)]
pub struct Job {
    pub id: String,
    pub repo: String,
    pub sha: String,
    pub base: String,
    pub event: String,
    pub pull: i64,
    pub check: String,
    pub run: String,
    pub shard: i64,
    pub shards: i64,
    pub timeout_ms: i64,
    #[sqlx(skip)]
    pub secrets: Vec<String>,
    pub claim: String,
}

#[derive(Debug, Serialize, Deserialize, FromRow)]
pub struct CheckStatus {
    pub name: String,
    pub state: String,
    pub summary: String,
    #[sqlx(skip)]
    pub jobs: Vec<JobStatus>,
}

#[derive(Debug, Serialize, Deserialize, FromRow)]
pub struct JobStatus {
    pub id: String,
    pub shard: i64,
    pub state: String,
    pub summary: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobClaim {
    pub labels: Vec<String>,
    #[serde(default)]
    pub main_only: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MainChecks {
    pub sha: String,
    pub checks: Vec<CheckStatus>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Rerun {
    pub pull: Option<i64>,
    #[serde(default)]
    pub main: bool,
    pub check: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobBeat {
    pub claim: String,
    pub log: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobControl {
    pub cancel: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobResult {
    pub claim: String,
    pub success: bool,
    pub log: String,
    pub summary: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobLog {
    pub log: String,
    pub next: i64,
    pub more: bool,
    pub state: String,
}
