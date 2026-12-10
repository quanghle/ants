//! What the forge holds of pull requests and check runs in [`FORGE_STATE_BUCKET`], as the keeper reads it
//! ([`State`]): the forge's announcements `meta.<source>` (its origin and what its database covers), each pull request
//! `pull.<repo>.<n>` with its blockers and reviews, and each check run `run.<repo>.<run_id>`, the repository alone in a
//! key as the bucket is the account's own. A value whose key or URL does not fit, or whose source is not the active
//! one, is as good as absent.
//!
//! Every time here is the NATS server's: when a key was put is the stamp its message got, and the clock the freshness
//! of an announcement is judged against is the server's too ([`server_now`]).

use std::collections::BTreeMap;

use ants_proto::{FORGE_STATE_BUCKET, UserId, subject};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;

use crate::records::direct_kv::{DirectKv, Entry};

/// How old the announcement of the active source may be for a key missing from its state to mean the item is gone.
pub(super) const FRESH: TimeDelta = TimeDelta::minutes(5);

/// The forge's announcement of itself, put at each start and each time it covers more of its database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Meta {
    /// The origin of its URLs, with no trailing slash.
    pub base_url: String,
    /// What the state holds of its database: every change committed before this time has its keys put.
    pub covered: DateTime<Utc>,
    /// When the server stored the announcement.
    pub put_at: DateTime<Utc>,
}

/// How a pull request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PullState {
    Open,
    Closed,
    Landed,
}

impl PullState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Landed => "landed",
        }
    }
}

/// One thing that blocks a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Blocker {
    /// Whether the ant acts on it.
    #[serde(default)]
    pub act: bool,
    pub text: String,
}

/// One review posted on a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Review {
    pub reviewer: UserId,
    pub verdict: String,
    pub sha: String,
    #[serde(default)]
    pub at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub body: Option<String>,
}

/// A pull request as the forge keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Pull {
    pub source: String,
    pub base_url: String,
    pub repo: String,
    pub pull: u64,
    pub url: String,
    pub state: PullState,
    #[serde(default)]
    pub merge_sha: Option<String>,
    #[serde(default)]
    pub blockers: Vec<Blocker>,
    #[serde(default)]
    pub reviews: Vec<Review>,
}

/// How a check run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RunState {
    Queued,
    Running,
    Success,
    Failure,
    Cancelled,
    Skipped,
}

impl RunState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Cancelled => "cancelled",
            Self::Skipped => "skipped",
        }
    }

    pub fn ended(self) -> bool {
        !matches!(self, Self::Queued | Self::Running)
    }
}

/// A check run as the forge keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Run {
    pub source: String,
    pub base_url: String,
    pub repo: String,
    pub run_id: String,
    pub url: String,
    pub name: String,
    pub state: RunState,
    #[serde(default)]
    pub runner: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub log_tail: Option<String>,
}

#[derive(Deserialize)]
struct MetaValue {
    base_url: String,
    covered: DateTime<Utc>,
}

/// What the keeper read of the bucket: each kind of key, as of the stream sequence [`State::upto`].
#[derive(Debug, Default)]
pub(super) struct State {
    upto: u64,
    metas: BTreeMap<String, Meta>,
    pulls: BTreeMap<(String, u64), Pull>,
    runs: BTreeMap<(String, String), Run>,
}

/// Whether `text` names a source, a repository or a run as the forge's keys do.
pub(super) fn token(text: &str, upper: bool) -> bool {
    !text.is_empty()
        && text.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b) || (upper && b.is_ascii_uppercase())
        })
}

/// Whether `origin` is the origin of a forge's URLs: a scheme and a host, no path, no trailing slash.
pub(super) fn origin_ok(origin: &str) -> bool {
    let host = origin.strip_prefix("https://").or_else(|| origin.strip_prefix("http://"));
    host.is_some_and(|host| {
        !host.is_empty()
            && !host.contains(['@', '/', '?', '#', '\\'])
            && !host.chars().any(|c| c.is_whitespace() || c.is_control())
    })
}

impl State {
    /// Take what the bucket stored after the sequence the state is of. Whether it changed, or why the bucket cannot be
    /// read (it has not been created, as on a colony with no forge).
    pub async fn refresh(&mut self, kv: &DirectKv) -> Result<bool> {
        let entries = kv.entries_after(">", self.upto).await?;
        let mut changed = false;
        for entry in entries {
            self.upto = self.upto.max(entry.seq());
            if let Entry::Put { key, value, at, .. } = entry {
                changed |= self.take(&key, value.as_deref(), at.into());
            }
        }
        Ok(changed)
    }

    /// Take the change of `key`; whether it changed what the state holds.
    fn take(&mut self, key: &str, value: Option<&[u8]>, at: DateTime<Utc>) -> bool {
        let mut parts = key.splitn(3, '.');
        let (Some(kind), Some(first)) = (parts.next(), parts.next()) else { return false };
        let rest = parts.next();
        match (kind, rest) {
            ("meta", None) if token(first, true) => {
                let meta = value.and_then(|v| read::<MetaValue>(key, v)).filter(|m| origin_ok(&m.base_url));
                let meta = meta.map(|m| Meta { base_url: m.base_url, covered: m.covered, put_at: at });
                replace(&mut self.metas, first.to_owned(), meta)
            }
            ("pull", Some(number)) if token(first, false) => {
                let Ok(number) = number.parse::<u64>() else { return false };
                let pull = value.and_then(|v| read::<Pull>(key, v)).filter(|p| p.fits(first, number));
                replace(&mut self.pulls, (first.to_owned(), number), pull)
            }
            ("run", Some(run_id)) if token(first, false) && token(run_id, true) => {
                let run = value.and_then(|v| read::<Run>(key, v)).filter(|r| r.fits(first, run_id));
                replace(&mut self.runs, (first.to_owned(), run_id.to_owned()), run)
            }
            _ => false,
        }
    }

    /// The announcement the keeper goes by: the newest of the sources, by when the server stored it, and the source it
    /// announces. One forge to a colony's bus.
    pub fn active(&self) -> Option<(&str, &Meta)> {
        self.metas.iter().max_by_key(|(_, meta)| meta.put_at).map(|(source, meta)| (source.as_str(), meta))
    }

    /// Pull request `number` of `ACCOUNT/REPO`, if the active source has it: the key names the repository alone, the
    /// bucket being the account's own, so a pull request of another account is none.
    pub fn pull(&self, account: &str, repo: &str, number: u64) -> Option<&Pull> {
        let (source, _) = self.active()?;
        let pull = self.pulls.get(&(repo.to_owned(), number))?;
        (pull.source == source && pull.account() == account).then_some(pull)
    }

    /// Check run `run_id` of `ACCOUNT/REPO`, if the active source has it.
    pub fn run(&self, account: &str, repo: &str, run_id: &str) -> Option<&Run> {
        let (source, _) = self.active()?;
        let run = self.runs.get(&(repo.to_owned(), run_id.to_owned()))?;
        (run.source == source && run.account() == account).then_some(run)
    }
}

/// Put `value` under `key`, or remove the key without one; whether that changed `map`.
fn replace<K: Ord, V: PartialEq>(map: &mut BTreeMap<K, V>, key: K, value: Option<V>) -> bool {
    match value {
        Some(value) if map.get(&key) == Some(&value) => false,
        Some(value) => {
            map.insert(key, value);
            true
        }
        None => map.remove(&key).is_some(),
    }
}

fn read<T: for<'de> Deserialize<'de>>(key: &str, value: &[u8]) -> Option<T> {
    match serde_json::from_slice(value) {
        Ok(value) => Some(value),
        Err(e) => {
            tracing::warn!(key, error = %e, "ignoring an unreadable forge state value");
            None
        }
    }
}

/// `ACCOUNT/REPO` as `url` names it after `base_url` and before `tail`, if the account and the repository are tokens
/// and the repository is `repo`.
fn named<'a>(url: &'a str, base_url: &str, tail: &str, repo: &str) -> Option<&'a str> {
    let name = url.strip_prefix(base_url)?.strip_prefix('/')?.strip_suffix(tail)?;
    let (account, last) = name.split_once('/')?;
    (token(account, false) && last == repo).then_some(name)
}

impl Pull {
    /// The pull request's `ACCOUNT/REPO`, as its URL gives it.
    pub fn name(&self) -> &str {
        let path = self.url.strip_prefix(&self.base_url).and_then(|path| path.strip_prefix('/')).unwrap_or_default();
        path.rsplit_once('#').map_or(path, |(name, _)| name)
    }

    /// The account of the pull request's URL.
    pub fn account(&self) -> &str {
        self.name().split_once('/').map_or("", |(account, _)| account)
    }

    /// Whether the value of the key `pull.REPO.N` is of that pull request: its `repo` is the plain `REPO` or the full
    /// `ACCOUNT/REPO` and its URL is `BASE/ACCOUNT/REPO#N`.
    fn fits(&self, repo: &str, number: u64) -> bool {
        let name = named(&self.url, &self.base_url, &format!("#{number}"), repo);
        let ok = name.is_some_and(|name| self.repo == repo || self.repo == name)
            && self.pull == number
            && number > 0
            && token(&self.source, true)
            && origin_ok(&self.base_url);
        if !ok {
            tracing::warn!(repo, number, "ignoring a forge pull request whose value does not fit its key");
        }
        ok
    }
}

impl Run {
    /// The check run's `ACCOUNT/REPO`, as its URL gives it.
    pub fn name(&self) -> &str {
        let path = self.url.strip_prefix(&self.base_url).and_then(|path| path.strip_prefix('/')).unwrap_or_default();
        path.rsplit_once("/runs/").map_or(path, |(name, _)| name)
    }

    /// The account of the check run's URL.
    pub fn account(&self) -> &str {
        self.name().split_once('/').map_or("", |(account, _)| account)
    }

    /// Whether the value of the key `run.REPO.ID` is of that check run: its `repo` is the plain `REPO` or the full
    /// `ACCOUNT/REPO` and its URL is `BASE/ACCOUNT/REPO/runs/ID`.
    fn fits(&self, repo: &str, run_id: &str) -> bool {
        let name = named(&self.url, &self.base_url, &format!("/runs/{run_id}"), repo);
        let ok = name.is_some_and(|name| self.repo == repo || self.repo == name)
            && self.run_id == run_id
            && token(&self.source, true)
            && origin_ok(&self.base_url);
        if !ok {
            tracing::warn!(repo, run_id, "ignoring a forge check run whose value does not fit its key");
        }
        ok
    }
}

/// The server's clock now, as it stamps the answer to a stream info request of the bucket.
pub(super) async fn server_now(js: &jetstream::Context) -> Result<DateTime<Utc>> {
    #[derive(Deserialize)]
    struct Info {
        ts: Option<DateTime<Utc>>,
        error: Option<serde_json::Value>,
    }
    let info = format!("STREAM.INFO.{}", subject::kv_stream(FORGE_STATE_BUCKET));
    let answer: Info = js.request(info, &serde_json::json!({})).await.context("asking the server for the time")?;
    if let Some(error) = answer.error {
        anyhow::bail!("the server answered {error} to a stream info request");
    }
    answer.ts.context("the server's stream info carries no time")
}

#[cfg(test)]
mod tests {
    //! The forge's keys name the repository alone, its values the account too: which values a key takes and which pull
    //! requests and check runs of an account the state finds.

    use super::*;

    const BASE: &str = "https://hub.example";

    fn state() -> State {
        let mut state = State::default();
        let meta = serde_json::json!({ "base_url": BASE, "covered": "2026-12-10T09:00:00Z" });
        assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), Utc::now()));
        state
    }

    fn pull(repo: &str, url: &str) -> Vec<u8> {
        let value = serde_json::json!({
            "source": "s1", "base_url": BASE, "repo": repo, "pull": 7, "url": url, "state": "open",
        });
        serde_json::to_vec(&value).unwrap()
    }

    fn run(repo: &str, url: &str) -> Vec<u8> {
        let value = serde_json::json!({
            "source": "s1", "base_url": BASE, "repo": repo, "run_id": "R-1", "url": url, "name": "test",
            "state": "running",
        });
        serde_json::to_vec(&value).unwrap()
    }

    #[test]
    fn a_pull_request_is_found_by_account_and_repository_under_the_plain_key() {
        let mut state = state();
        let at = Utc::now();
        assert!(state.take("pull.ants.7", Some(&pull("quang/ants", "https://hub.example/quang/ants#7")), at));
        let found = state.pull("quang", "ants", 7).unwrap();
        assert_eq!((found.name(), found.account()), ("quang/ants", "quang"));
        assert!(state.pull("other", "ants", 7).is_none(), "the bucket is the account's own");
        assert!(state.pull("quang", "ants", 8).is_none());
        assert!(state.pull("quang", "tools", 7).is_none());
    }

    #[test]
    fn the_plain_repo_of_a_value_is_read_as_the_full_name() {
        let mut state = state();
        assert!(state.take("pull.ants.7", Some(&pull("ants", "https://hub.example/quang/ants#7")), Utc::now()));
        assert!(state.pull("quang", "ants", 7).is_some());
    }

    #[test]
    fn a_pull_request_whose_value_does_not_fit_its_key_is_ignored() {
        let mut state = state();
        let at = Utc::now();
        for (key, repo, url) in [
            ("pull.ants.7", "quang/ants", "https://hub.example/ants#7"),
            ("pull.ants.7", "quang/ants", "https://hub.example/quang/tools#7"),
            ("pull.ants.7", "quang/ants", "https://hub.example/quang/ants#8"),
            ("pull.ants.7", "quang/tools", "https://hub.example/quang/ants#7"),
            ("pull.ants.7", "quang/ants", "https://other.example/quang/ants#7"),
            ("pull.quang/ants.7", "quang/ants", "https://hub.example/quang/ants#7"),
        ] {
            assert!(!state.take(key, Some(&pull(repo, url)), at), "{key} {repo} {url}");
        }
        assert!(state.pulls.is_empty());
    }

    #[test]
    fn a_check_run_is_found_by_account_and_repository_under_the_plain_key() {
        let mut state = state();
        let at = Utc::now();
        assert!(state.take("run.ants.R-1", Some(&run("quang/ants", "https://hub.example/quang/ants/runs/R-1")), at));
        let found = state.run("quang", "ants", "R-1").unwrap();
        assert_eq!((found.name(), found.account()), ("quang/ants", "quang"));
        assert!(state.run("other", "ants", "R-1").is_none());
        assert!(state.run("quang", "ants", "R-2").is_none());
    }

    #[test]
    fn a_check_run_whose_value_does_not_fit_its_key_is_ignored() {
        let mut state = state();
        let at = Utc::now();
        for (repo, url) in [
            ("quang/ants", "https://hub.example/ants/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/tools/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/ants/runs/R-2"),
        ] {
            assert!(!state.take("run.ants.R-1", Some(&run(repo, url)), at), "{repo} {url}");
        }
        assert!(state.runs.is_empty());
    }
}
