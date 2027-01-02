//! What the forge holds of pull requests and check runs in [`FORGE_STATE_BUCKET`], as the keeper reads it
//! ([`State`]): the forge's announcements `meta.<source>` (its origin, its account and what its database covers), each
//! pull request `pull.<account>.<repo>.<n>` with its blockers and reviews, and each check run
//! `run.<account>.<repo>.<run_id>`, the bucket being the bus's, shared by the accounts of the forge. A value whose key
//! or URL does not fit, or whose source is not the active one, is as good as absent.
//!
//! Every time here is the NATS server's: when a key was put is the stamp its message got, and the clock the freshness
//! of an announcement is judged against is the server's too ([`crate::bus::server_now`]).

use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(doc)]
use ants_proto::FORGE_STATE_BUCKET;
use ants_proto::UserId;
use ants_proto::forge::{ForgeKey, ForgePull, ForgePullState, ForgeRename, ForgeRun, ForgeValue};
use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};

use crate::records::direct_kv::{DirectKv, Entry};

/// What a read of the parties to a pull request's review is for, and so which states of the pull request serve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::tasks::keeper) enum ReviewRead {
    /// Requesting reviews, as a wait on review is set: the pull request must be open.
    Request,
    /// The keeper following up a wait on review set before: the pull request open or landed, its reviews still
    /// closing with their verdicts once an approval merged it; one closed unlanded can no longer fire the wait.
    FollowUp,
    /// A review closing with its verdict: the pull request open, landed or closed.
    Verdict,
}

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
#[derive(Clone, Debug, Default)]
pub(super) struct State {
    upto: u64,
    aliases: u64,
    metas: BTreeMap<String, Meta>,
    renames: BTreeMap<String, ForgeRename>,
    pulls: BTreeMap<(String, String, u64), (Arc<ForgePull>, u64)>,
    runs: BTreeMap<(String, String, String), Arc<ForgeRun>>,
}

impl State {
    /// Take what the bucket stored after the sequence the state is of.
    pub(super) fn apply(&mut self, entries: Vec<Entry>) -> bool {
        let mut changed = false;
        let upto = entries.iter().map(Entry::seq).max().unwrap_or(self.upto).max(self.upto);
        for entry in entries {
            if let Entry::Put { seq, key, value, at } = entry {
                changed |= self.take_at(&key, value.as_deref(), at.into(), seq);
            }
        }
        self.upto = upto;
        changed
    }

    pub(super) fn advance(&mut self, last: u64) {
        self.upto = self.upto.max(last);
    }

    /// Take the announcements `meta.<source>` of the bucket alone.
    pub async fn refresh_metas(&mut self, kv: &DirectKv) -> Result<()> {
        let entries = kv.entries_after("meta.*", 0).await?;
        self.metas.clear();
        for entry in entries {
            if let Entry::Put { key, value, at, .. } = entry {
                self.take(&key, value.as_deref(), at.into());
            }
        }
        Ok(())
    }

    /// Take the change of `key`; whether it changed what the state holds.
    pub(super) fn take(&mut self, key: &str, value: Option<&[u8]>, at: DateTime<Utc>) -> bool {
        self.take_at(key, value, at, 0)
    }

    fn take_at(&mut self, key: &str, value: Option<&[u8]>, at: DateTime<Utc>, seq: u64) -> bool {
        let Ok(parsed) = ForgeKey::parse(key) else { return false };
        if matches!(parsed, ForgeKey::CiRecurrence { .. }) {
            return false;
        }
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
                if let Some(pull) = pull {
                    let key = (account, repo, number);
                    let old = self.pulls.get(&key);
                    if old.is_some_and(|(old, _)| old.as_ref() == &pull) && seq == 0 {
                        return false;
                    }
                    let pull = match old {
                        Some((old, _)) if old.as_ref() == &pull => Arc::clone(old),
                        _ => Arc::new(pull),
                    };
                    self.pulls.insert(key, (pull, seq));
                    true
                } else {
                    self.pulls.remove(&(account, repo, number)).is_some()
                }
            }
            (ForgeKey::Run { account, repo, run_id }, value) => {
                let run = match value {
                    Some(ForgeValue::Run(run)) => Some(*run),
                    _ => None,
                };
                let run = run.map(|run| {
                    self.runs
                        .get(&(account.clone(), repo.clone(), run_id.clone()))
                        .filter(|old| old.as_ref() == &run)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(run))
                });
                replace(&mut self.runs, (account, repo, run_id), run)
            }
            (ForgeKey::Rename { old }, value) => {
                let rename = match value {
                    Some(ForgeValue::Rename(rename)) => Some(rename),
                    _ => None,
                };
                let changed = replace(&mut self.renames, old, rename);
                if changed {
                    self.alias_changed(seq);
                }
                changed
            }
            (ForgeKey::Clock { .. } | ForgeKey::CiRecurrence { .. }, _) => false,
        }
    }

    /// The announcement the keeper goes by: the newest of the sources, by when the server stored it, and the source it
    /// announces. One forge to a colony's bus.
    pub fn active(&self) -> Option<(&str, &Meta)> {
        self.metas.iter().max_by_key(|(_, meta)| meta.put_at).map(|(source, meta)| (source.as_str(), meta))
    }

    /// The effective coverage for `account` when the active announcement and that coverage are both fresh.
    pub(super) fn fresh(&self, now: DateTime<Utc>, account: &str) -> Option<DateTime<Utc>> {
        let (_, meta) = self.active()?;
        if !(TimeDelta::zero()..FRESH).contains(&(now - meta.put_at)) {
            return None;
        }
        let coverage = if self.resolve_account(account) == meta.account {
            meta.covered
        } else {
            meta.covered.min(meta.boards_covered?)
        };
        (TimeDelta::zero()..FRESH).contains(&(now - coverage)).then_some(coverage)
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

    pub(super) fn account_resolved<'a>(&'a self, account: &'a str) -> Option<&'a str> {
        let resolved = self.resolve_account(account);
        (resolved != account || !self.renames.contains_key(account)).then_some(resolved)
    }

    pub(super) async fn refresh_renames(&mut self, kv: &DirectKv) -> Result<bool> {
        let entries = kv.entries_after("rename.*", 0).await?;
        Ok(self.replace_renames(entries))
    }

    pub(super) fn has_renames(&self) -> bool {
        !self.renames.is_empty()
    }

    pub(super) fn renames_match(&self, entries: &[Entry]) -> bool {
        let mut found = BTreeMap::new();
        for entry in entries {
            let Entry::Put { key, value, .. } = entry else { continue };
            let Ok(ForgeKey::Rename { old }) = ForgeKey::parse(key) else { continue };
            let value = value.as_deref().and_then(|v| ForgeKey::rename(&old).ok()?.read(v).ok());
            if let Some(ForgeValue::Rename(rename)) = value {
                found.insert(old, rename);
            } else {
                found.remove(&old);
            }
        }
        found == self.renames
    }

    pub(super) fn replace_renames(&mut self, entries: Vec<Entry>) -> bool {
        let previous = std::mem::take(&mut self.renames);
        for entry in entries {
            if let Entry::Put { seq, key, value, at } = entry {
                self.take_at(&key, value.as_deref(), at.into(), seq);
            }
        }
        let changed = previous != self.renames;
        if changed {
            self.alias_changed(self.upto);
        }
        changed
    }

    fn alias_changed(&mut self, seq: u64) {
        self.aliases = if seq == 0 { self.aliases + 1 } else { self.aliases.max(seq) };
    }

    pub fn bus_account(&self, source: &str) -> Option<&str> {
        self.metas.get(source).map(|meta| meta.account.as_str())
    }

    pub async fn for_notice(kv: &DirectKv, source: &str) -> Result<Self> {
        let mut state = Self::default();
        state.refresh_metas(kv).await?;
        if state.active().is_some_and(|(active, _)| active == source) {
            state.refresh_renames(kv).await?;
        }
        Ok(state)
    }

    /// Pull request `number` of `ACCOUNT/REPO`, if the active source has it.
    pub fn pull(&self, account: &str, repo: &str, number: u64) -> Option<&ForgePull> {
        let (source, _) = self.active()?;
        let (pull, _) = self.pulls.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), number))?;
        (pull.source == source).then_some(pull.as_ref())
    }

    pub(super) fn pull_shared(&self, account: &str, repo: &str, number: u64) -> Option<Arc<ForgePull>> {
        let (source, _) = self.active()?;
        let (pull, _) = self.pulls.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), number))?;
        (pull.source == source).then(|| Arc::clone(pull))
    }

    pub(super) fn pull_revision(&self, account: &str, repo: &str, number: u64) -> u64 {
        self.pulls.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), number)).map_or(0, |(_, seq)| *seq)
    }

    pub(super) fn alias_revision(&self) -> u64 {
        self.aliases
    }

    pub(super) fn revision(&self) -> u64 {
        self.upto
    }

    /// Missing provenance blocks review. A known foreign member excludes no local user. What the read is `for_` decides
    /// which states of the pull request serve ([`ReviewRead`]).
    pub(super) fn review_parties(
        &self,
        pull: &ForgePull,
        head: Option<&str>,
        for_: ReviewRead,
    ) -> Result<(Option<UserId>, Option<UserId>), &'static str> {
        let (source, meta) = self.active().ok_or("restore the active forge announcement before requesting review")?;
        if pull.source != source || !pull.base_url.eq_ignore_ascii_case(&meta.base_url) {
            return Err("refresh the pull request from the active forge before requesting review");
        }
        let serves = match for_ {
            ReviewRead::Request => pull.state == ForgePullState::Open,
            ReviewRead::FollowUp => pull.state != ForgePullState::Closed,
            ReviewRead::Verdict => true,
        };
        if !serves {
            return Err("link an open pull request before requesting review");
        }
        if !ants_proto::is_commit_sha(&pull.head) || head.is_some_and(|h| !pull.head.eq_ignore_ascii_case(h)) {
            return Err("request review again with the exact current pull request head");
        }
        let Some(author) = &pull.author_member else {
            return Err("ask the forge to publish the pull request author, then request review again");
        };
        // The forge publishes a last pusher only from a verified push of the head, never from the opener.
        let Some(pusher) = &pull.last_pusher else {
            return Err("the forge holds no verified push of this head, so its last pusher is unknown: push the head \
                again as a member (an empty commit will do), then request review again with the new head");
        };
        Ok((super::local(author, self, source).cloned(), super::local(pusher, self, source).cloned()))
    }

    /// The check runs of the active source that check `pull` at its head and have not ended.
    pub fn running(&self, pull: &ForgePull) -> Vec<&ForgeRun> {
        let Some((source, _)) = self.active() else { return Vec::new() };
        self.runs
            .values()
            .filter(|run| run.source == source && run.repo == pull.repo && run.pull == Some(pull.pull))
            .filter(|run| !run.state.ended() && !pull.head.is_empty() && run.sha.eq_ignore_ascii_case(&pull.head))
            .map(AsRef::as_ref)
            .collect()
    }

    /// Check run `run_id` of `ACCOUNT/REPO`, if the active source has it.
    pub fn run(&self, account: &str, repo: &str, run_id: &str) -> Option<&ForgeRun> {
        let (source, _) = self.active()?;
        let run = self.runs.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), run_id.to_owned()))?;
        (run.source == source).then_some(run.as_ref())
    }

    pub(super) fn run_shared(&self, account: &str, repo: &str, run_id: &str) -> Option<Arc<ForgeRun>> {
        self.run(account, repo, run_id)?;
        self.runs.get(&(self.resolve_account(account).to_owned(), repo.to_owned(), run_id.to_owned())).cloned()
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

    #[test]
    fn fresh_coverage_uses_the_resolved_account_and_the_older_foreign_board_watermark() {
        let now = Utc::now();
        let mut state = State::default();
        let announce = |state: &mut State, covered: DateTime<Utc>, boards: Option<DateTime<Utc>>| {
            let meta = serde_json::json!({
                "base_url": BASE, "covered": covered, "account": "quang", "boards_covered": boards,
            });
            state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now);
        };
        let rename = serde_json::json!({"source":"s1","old":"alias","new":"quang"});
        state.take("rename.alias", Some(&serde_json::to_vec(&rename).unwrap()), now);
        let recent = now - TimeDelta::minutes(1);
        let older = now - TimeDelta::minutes(2);
        let stale = now - FRESH;
        announce(&mut state, recent, Some(older));
        assert_eq!(state.fresh(now, "quang"), Some(recent));
        assert_eq!(state.fresh(now, "alias"), Some(recent));
        assert_eq!(state.fresh(now, "other"), Some(older));
        announce(&mut state, older, Some(recent));
        assert_eq!(state.fresh(now, "other"), Some(older));
        announce(&mut state, recent, None);
        assert_eq!(state.fresh(now, "quang"), Some(recent));
        assert_eq!(state.fresh(now, "other"), None);
        announce(&mut state, recent, Some(stale));
        assert_eq!(state.fresh(now, "quang"), Some(recent));
        assert_eq!(state.fresh(now, "other"), None);
        announce(&mut state, stale, Some(recent));
        assert_eq!(state.fresh(now, "quang"), None);
        assert_eq!(state.fresh(now, "other"), None);
        assert_eq!(state.fresh(now - TimeDelta::seconds(1), "quang"), None);
    }

    #[test]
    fn review_parties_follow_the_current_head_and_require_both_members() {
        let mut state = state();
        let mut value: serde_json::Value =
            serde_json::from_slice(&pull("quang/ants", "https://hub.example/quang/ants#7", "abc1234")).unwrap();
        let rename = serde_json::json!({"source":"s1","old":"acme","new":"quang"});
        state.take("rename.acme", Some(&serde_json::to_vec(&rename).unwrap()), Utc::now());
        value["author_member"] = "acme/dev-b".into();
        for (head, pusher, expected) in [
            ("abc1234", "acme/dev-a", Some("dev-a")),
            ("def5678", "acme/alice", Some("alice")),
            ("fed9876", "other/alice", None),
        ] {
            value["head"] = head.into();
            value["last_pusher"] = pusher.into();
            state.take("pull.quang.ants.7", Some(&serde_json::to_vec(&value).unwrap()), Utc::now());
            let snapshot = state.pull("quang", "ants", 7).unwrap();
            let (author, last) = state.review_parties(snapshot, Some(head), ReviewRead::Request).unwrap();
            assert_eq!(author.unwrap().as_str(), "dev-b");
            assert_eq!(last.as_ref().map(UserId::as_str), expected);
            assert!(state.review_parties(snapshot, Some(&head[..6]), ReviewRead::Request).is_err());
            if head != "abc1234" {
                assert!(state.review_parties(snapshot, Some("abc1234"), ReviewRead::Request).is_err());
            }
        }
        for field in ["author_member", "last_pusher"] {
            let mut unknown = value.clone();
            unknown.as_object_mut().unwrap().remove(field);
            state.take("pull.quang.ants.7", Some(&serde_json::to_vec(&unknown).unwrap()), Utc::now());
            assert!(state.review_parties(state.pull("quang", "ants", 7).unwrap(), None, ReviewRead::Request).is_err());
        }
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
    fn recurrence_keys_and_malformed_capabilities_leave_wait_state_available() {
        let mut state = state();
        let at = Utc::now();
        let meta = br#"{"base_url":"https://hub.example","account":"quang","covered":"2026-12-10T09:00:00Z",
                        "ci_recurrence":{"schema_version":1,"generation":"malformed"}}"#;
        assert!(state.take("meta.s1", Some(meta), at));
        assert!(state.take(
            "pull.quang.ants.7",
            Some(&pull("quang/ants", "https://hub.example/quang/ants#7", "aaa")),
            at
        ));
        assert!(state.take(
            "run.quang.ants.R-1",
            Some(&run("quang/ants", "https://hub.example/quang/ants/runs/R-1", "aaa")),
            at
        ));
        assert!(!state.take("ci_recurrence.quang.ants", Some(b"malformed"), at));
        assert!(!state.take("ci_recurrence.quang.ants", None, at));
        assert_eq!(state.active().unwrap().0, "s1");
        assert!(state.pulls.contains_key(&("quang".into(), "ants".into(), 7)));
        assert!(state.run("quang", "ants", "R-1").is_some());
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
