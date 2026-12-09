//! What the server and its clients say to each other.

use serde::{Deserialize, Serialize};

pub fn now_ms() -> i64 {
    let since = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Serialize, Deserialize)]
pub struct SigningKey {
    #[serde(skip)]
    pub id: String,
    pub member: String,
    pub format: String,
    pub key: String,
    pub fingerprint: String,
    pub added_at: i64,
    pub removed_at: i64,
    pub revoked: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NewKey {
    pub key: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct KeyChange {
    pub fingerprint: String,
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Repo {
    #[serde(skip)]
    pub id: String,
    pub name: String,
    pub owner: String,
    pub default_branch: String,
    /// How many approvals a pull request needs.
    pub approvals: i64,
    #[serde(with = "lines")]
    pub approvers: String,
    #[serde(with = "lines")]
    pub require: String,
    pub queue_depth: i64,
    #[serde(default)]
    pub signed: i64,
}

impl Repo {
    pub fn requires(&self, name: &str) -> bool {
        name == "ci.toml" || self.require.is_empty() || self.require.lines().any(|required| required == name)
    }
}

mod lines {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(text: &str, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(text.lines())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
        Ok(Vec::<String>::deserialize(deserializer)?.join("\n"))
    }
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub armed: String,
    pub armed_by: String,
    #[serde(skip)]
    pub gate_failure: String,
    #[serde(skip)]
    pub gate_conflict: String,
    #[serde(skip)]
    pub gate_ready: i64,
    pub created_at: i64,
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub queue: Option<QueueEntry>,
    /// Why it cannot be merged yet.
    pub blockers: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PullDetails {
    #[serde(flatten)]
    pub view: PullView,
    /// What the pull request adds to its base, newest first.
    pub commits: Vec<PullCommit>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PullCommit {
    pub sha: String,
    pub subject: String,
    pub author: String,
    pub signature: Signature,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Signature {
    pub state: SignatureState,
    /// The registered principal, only when verified.
    pub signer: Option<String>,
    /// The SSH key fingerprint, if Git could determine it.
    pub fingerprint: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignatureState {
    Verified,
    Unverified,
    Unsigned,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NewRepo {
    pub name: String,
    pub approvals: i64,
    #[serde(default)]
    pub signed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RepoChange {
    pub approvals: Option<i64>,
    pub approvers: Option<Vec<String>>,
    pub require: Option<Vec<String>>,
    pub queue_depth: Option<i64>,
    pub signed: Option<bool>,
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
#[serde(default)]
pub struct Merge {
    pub squash: bool,
    pub cancel: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueueEntry {
    pub position: usize,
    pub number: i64,
    pub state: String,
    pub sha: String,
    pub base: String,
    pub checks: Vec<CheckStatus>,
}

/// A CI job, as a runner claims it.
#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Serialize, Deserialize)]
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
    #[cfg_attr(unix, sqlx(skip))]
    pub secrets: Vec<String>,
    pub claim: String,
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CheckStatus {
    pub name: String,
    pub state: String,
    pub summary: String,
    #[cfg_attr(unix, sqlx(skip))]
    pub jobs: Vec<JobStatus>,
}

#[cfg_attr(unix, derive(sqlx::FromRow))]
#[derive(Debug, Serialize, Deserialize)]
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
