//! What the forge holds of pull requests and check runs in [`FORGE_STATE_BUCKET`], as the keeper reads it
//! ([`State`]): the forge's announcements `meta.<source>` (its origin, its account and what its database covers), each
//! pull request `pull.<account>.<repo>.<n>` with its blockers and reviews, and each check run
//! `run.<account>.<repo>.<run_id>`, the bucket being the bus's, shared by the accounts of the forge. A value whose key
//! or URL does not fit, or whose source is not the active one, is as good as absent.
//!
//! Every time here is the NATS server's: when a key was put is the stamp its message got, and the clock the freshness
//! of an announcement is judged against is the server's too ([`server_now`]).

use std::collections::BTreeMap;

use ants_proto::forge::{ForgeKey, ForgePull, ForgeRename, ForgeRun, ForgeValue};
use ants_proto::{FORGE_STATE_BUCKET, subject};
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
    /// The account of the bus it serves: the members of it are the colony's own.
    pub account: String,
    /// What the state holds of the boards of other accounts, when the forge says: every change committed before this
    /// time has its keys put.
    pub boards_covered: Option<DateTime<Utc>>,
    /// When the server stored the announcement.
    pub put_at: DateTime<Utc>,
}

/// What the keeper read of the bucket: each kind of key, as of the stream sequence [`State::upto`].
#[derive(Debug, Default)]
pub(super) struct State {
    upto: u64,
    metas: BTreeMap<String, Meta>,
    renames: BTreeMap<String, ForgeRename>,
    pulls: BTreeMap<(String, String, u64), ForgePull>,
    runs: BTreeMap<(String, String, String), ForgeRun>,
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
        // TTL expiry leaves no delete marker. Reconcile cached aliases with the live keys.
        if !self.renames.is_empty() {
            changed |= self.replace_renames(kv.entries_after("rename.*", 0).await?);
        }
        Ok(changed)
    }

    /// Take the announcements `meta.<source>` of the bucket alone.
    pub async fn refresh_metas(&mut self, kv: &DirectKv) -> Result<()> {
        for entry in kv.entries_after("meta.*", 0).await? {
            if let Entry::Put { key, value, at, .. } = entry {
                self.take(&key, value.as_deref(), at.into());
            }
        }
        Ok(())
    }

    /// Take the change of `key`; whether it changed what the state holds.
    pub(super) fn take(&mut self, key: &str, value: Option<&[u8]>, at: DateTime<Utc>) -> bool {
        let Ok(parsed) = ForgeKey::parse(key) else { return false };
        let value = value.and_then(|v| match parsed.read(v) {
            Ok(value) => Some(value),
            Err(e) => {
                tracing::warn!(key, error = %e, "ignoring a forge state value that is unreadable or does not fit its key");
                None
            }
        });
        match (parsed, value) {
            (ForgeKey::Meta { source }, value) => {
                let meta = match value {
                    Some(ForgeValue::Meta(m)) => Some(Meta {
                        base_url: m.base_url,
                        covered: m.covered,
                        account: m.account,
                        boards_covered: m.boards_covered,
                        put_at: at,
                    }),
                    _ => None,
                };
                replace(&mut self.metas, source, meta)
            }
            (ForgeKey::Pull { account, repo, number }, value) => {
                let pull = match value {
                    Some(ForgeValue::Pull(pull)) => Some(*pull),
                    _ => None,
                };
                replace(&mut self.pulls, (account, repo, number), pull)
            }
            (ForgeKey::Run { account, repo, run_id }, value) => {
                let run = match value {
                    Some(ForgeValue::Run(run)) => Some(*run),
                    _ => None,
                };
                replace(&mut self.runs, (account, repo, run_id), run)
            }
            (ForgeKey::Rename { old }, value) => {
                let rename = match value {
                    Some(ForgeValue::Rename(rename)) => Some(rename),
                    _ => None,
                };
                replace(&mut self.renames, old, rename)
            }
            (ForgeKey::Clock { .. }, _) => false,
        }
    }

    /// The announcement the keeper goes by: the newest of the sources, by when the server stored it, and the source it
    /// announces. One forge to a colony's bus.
    pub fn active(&self) -> Option<(&str, &Meta)> {
        self.metas.iter().max_by_key(|(_, meta)| meta.put_at).map(|(source, meta)| (source.as_str(), meta))
    }

    // Filter on read so announcement order and source switches cannot leave stale aliases active.
    pub fn resolve_account<'a>(&'a self, account: &'a str) -> &'a str {
        let Some((source, _)) = self.active() else { return account };
        let mut current = account;
        for _ in 0..=8 {
            let Some(rename) = self.renames.get(current).filter(|r| r.source == source) else { return current };
            current = &rename.new;
        }
        // A cycle or a chain longer than eight hops has no trusted destination.
        account
    }

    fn replace_renames(&mut self, entries: Vec<Entry>) -> bool {
        let previous = std::mem::take(&mut self.renames);
        for entry in entries {
            if let Entry::Put { key, value, at, .. } = entry {
                self.take(&key, value.as_deref(), at.into());
            }
        }
        previous != self.renames
    }

    pub fn bus_account(&self, source: &str) -> Option<&str> {
        self.metas.get(source).map(|meta| meta.account.as_str())
    }

    pub async fn for_notice(kv: &DirectKv, source: &str) -> Result<Self> {
        let mut state = Self::default();
        state.refresh_metas(kv).await?;
        if state.active().is_some_and(|(active, _)| active == source) {
            state.replace_renames(kv.entries_after("rename.*", 0).await?);
        }
        Ok(state)
    }

    /// Pull request `number` of `ACCOUNT/REPO`, if the active source has it.
    pub fn pull(&self, account: &str, repo: &str, number: u64) -> Option<&ForgePull> {
        let (source, _) = self.active()?;
        let pull = self.pulls.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), number))?;
        (pull.source == source).then_some(pull)
    }

    /// Check run `run_id` of `ACCOUNT/REPO`, if the active source has it.
    pub fn run(&self, account: &str, repo: &str, run_id: &str) -> Option<&ForgeRun> {
        let (source, _) = self.active()?;
        let run = self.runs.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), run_id.to_owned()))?;
        (run.source == source).then_some(run)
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
    //! The forge's keys and values name the account and the repository: which values a key takes and which pull
    //! requests and check runs of an account the state finds, the same repository name of two accounts being two.

    use super::*;

    const BASE: &str = "https://hub.example";

    fn state() -> State {
        let mut state = State::default();
        let meta = serde_json::json!({
            "base_url": BASE, "covered": "2026-12-10T09:00:00Z", "account": "quang",
            "boards_covered": "2026-12-10T08:00:00Z",
        });
        assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), Utc::now()));
        state
    }

    fn pull(repo: &str, url: &str, head: &str) -> Vec<u8> {
        let value = serde_json::json!({
            "source": "s1", "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": repo, "pull": 7, "url": url,
            "head": head, "state": "open", "blockers": [], "reviews": [],
        });
        serde_json::to_vec(&value).unwrap()
    }

    fn run(repo: &str, url: &str, sha: &str) -> Vec<u8> {
        let value = serde_json::json!({
            "source": "s1", "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": repo, "run_id": "R-1",
            "url": url, "name": "test", "sha": sha, "state": "running",
        });
        serde_json::to_vec(&value).unwrap()
    }

    #[test]
    fn the_announcement_tells_the_account_and_what_it_covers_of_the_boards() {
        let state = state();
        let (source, meta) = state.active().unwrap();
        assert_eq!((source, meta.account.as_str()), ("s1", "quang"));
        assert_eq!(meta.boards_covered, Some("2026-12-10T08:00:00Z".parse().unwrap()));
        let mut bare = State::default();
        let value = serde_json::json!({ "base_url": BASE, "covered": "2026-12-10T09:00:00Z", "account": "quang" });
        assert!(bare.take("meta.s1", Some(&serde_json::to_vec(&value).unwrap()), Utc::now()));
        assert_eq!(bare.active().unwrap().1.boards_covered, None);
        let no_account = serde_json::json!({ "base_url": BASE, "covered": "2026-12-10T09:00:00Z" });
        assert!(!State::default().take("meta.s2", Some(&serde_json::to_vec(&no_account).unwrap()), Utc::now()));
    }

    #[test]
    fn only_live_renames_of_the_active_source_lead_to_pulls_and_runs() {
        let mut state = state();
        let at = Utc::now();
        let rename = |state: &mut State, source: &str, old: &str, new: &str| {
            let value = serde_json::json!({"source":source,"old":old,"new":new});
            assert!(state.take(&format!("rename.{old}"), Some(&serde_json::to_vec(&value).unwrap()), at));
        };
        rename(&mut state, "s1", "old", "mid");
        rename(&mut state, "s2", "mid", "quang");
        assert_eq!(state.resolve_account("old"), "mid");
        rename(&mut state, "s1", "mid", "quang");
        state.take("pull.quang.ants.7", Some(&pull("quang/ants", "https://hub.example/quang/ants#7", "aaa")), at);
        state.take(
            "run.quang.ants.R-1",
            Some(&run("quang/ants", "https://hub.example/quang/ants/runs/R-1", "aaa")),
            at,
        );
        assert!(state.pull("old", "ants", 7).is_some());
        assert!(state.run("old", "ants", "R-1").is_some());
        rename(&mut state, "s1", "quang", "mid");
        assert_eq!(state.resolve_account("old"), "old");
        assert!(state.take("rename.mid", None, at));
        assert_eq!(state.resolve_account("old"), "mid");
        assert!(state.take("rename.old", None, at));
        assert_eq!(state.resolve_account("old"), "old");
        for n in 0..9 {
            rename(&mut state, "s1", &format!("a{n}"), &format!("a{}", n + 1));
        }
        assert_eq!(state.resolve_account("a0"), "a0");
        assert_eq!(state.resolve_account("a1"), "a9");
        assert!(state.replace_renames(Vec::new()));
        assert_eq!(state.resolve_account("a1"), "a1", "expired without a delete marker");
    }

    #[test]
    fn a_pull_request_is_found_by_account_and_repository() {
        let mut state = state();
        let at = Utc::now();
        let key = "pull.quang.ants.7";
        assert!(state.take(key, Some(&pull("quang/ants", "https://hub.example/quang/ants#7", "aaa")), at));
        let found = state.pull("quang", "ants", 7).unwrap();
        assert_eq!((found.name(), found.account()), ("quang/ants", "quang"));
        assert!(state.pull("other", "ants", 7).is_none());
        assert!(state.pull("quang", "ants", 8).is_none());
        assert!(state.pull("quang", "tools", 7).is_none());
    }

    #[test]
    fn two_accounts_repositories_of_one_name_are_two_pull_requests() {
        let mut state = state();
        let at = Utc::now();
        assert!(state.take(
            "pull.quang.ants.7",
            Some(&pull("quang/ants", "https://hub.example/quang/ants#7", "aaa")),
            at
        ));
        assert!(state.take(
            "pull.other.ants.7",
            Some(&pull("other/ants", "https://hub.example/other/ants#7", "bbb")),
            at
        ));
        assert_eq!(state.pull("quang", "ants", 7).unwrap().head, "aaa");
        assert_eq!(state.pull("other", "ants", 7).unwrap().head, "bbb");
        assert!(state.take("pull.other.ants.7", None, at), "a key purged");
        assert!(state.pull("other", "ants", 7).is_none());
        assert_eq!(state.pull("quang", "ants", 7).unwrap().head, "aaa", "the other account's key stays");
    }

    #[test]
    fn a_pull_request_whose_value_does_not_fit_its_key_is_ignored() {
        let mut state = state();
        let at = Utc::now();
        for (key, repo, url) in [
            ("pull.quang.ants.7", "ants", "https://hub.example/quang/ants#7"),
            ("pull.quang.ants.7", "quang/ants", "https://hub.example/ants#7"),
            ("pull.quang.ants.7", "quang/ants", "https://hub.example/quang/tools#7"),
            ("pull.quang.ants.7", "quang/ants", "https://hub.example/quang/ants#8"),
            ("pull.quang.ants.7", "quang/tools", "https://hub.example/quang/ants#7"),
            ("pull.quang.ants.7", "quang/ants", "https://other.example/quang/ants#7"),
            ("pull.other.ants.7", "quang/ants", "https://hub.example/quang/ants#7"),
            ("pull.quang.ants.7", "other/ants", "https://hub.example/other/ants#7"),
            ("pull.ants.7", "quang/ants", "https://hub.example/quang/ants#7"),
            ("pull.quang/ants.7", "quang/ants", "https://hub.example/quang/ants#7"),
        ] {
            assert!(!state.take(key, Some(&pull(repo, url, "aaa")), at), "{key} {repo} {url}");
        }
        assert!(state.pulls.is_empty());
    }

    #[test]
    fn a_check_run_is_found_by_account_and_repository() {
        let mut state = state();
        let at = Utc::now();
        let value = run("quang/ants", "https://hub.example/quang/ants/runs/R-1", "aaa");
        assert!(state.take("run.quang.ants.R-1", Some(&value), at));
        let found = state.run("quang", "ants", "R-1").unwrap();
        assert_eq!((found.name(), found.account()), ("quang/ants", "quang"));
        assert!(state.run("other", "ants", "R-1").is_none());
        assert!(state.run("quang", "ants", "R-2").is_none());
        let other = run("other/ants", "https://hub.example/other/ants/runs/R-1", "bbb");
        assert!(state.take("run.other.ants.R-1", Some(&other), at));
        assert_eq!(state.run("quang", "ants", "R-1").unwrap().sha, "aaa");
        assert_eq!(state.run("other", "ants", "R-1").unwrap().sha, "bbb");
    }

    #[test]
    fn a_check_run_whose_value_does_not_fit_its_key_is_ignored() {
        let mut state = state();
        let at = Utc::now();
        for (key, repo, url) in [
            ("run.quang.ants.R-1", "ants", "https://hub.example/quang/ants/runs/R-1"),
            ("run.quang.ants.R-1", "quang/ants", "https://hub.example/ants/runs/R-1"),
            ("run.quang.ants.R-1", "quang/ants", "https://hub.example/quang/tools/runs/R-1"),
            ("run.quang.ants.R-1", "quang/ants", "https://hub.example/quang/ants/runs/R-2"),
            ("run.other.ants.R-1", "quang/ants", "https://hub.example/quang/ants/runs/R-1"),
            ("run.ants.R-1", "quang/ants", "https://hub.example/quang/ants/runs/R-1"),
        ] {
            assert!(!state.take(key, Some(&run(repo, url, "aaa")), at), "{key} {repo} {url}");
        }
        assert!(state.runs.is_empty());
    }
}
