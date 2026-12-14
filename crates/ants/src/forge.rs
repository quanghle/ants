//! What `ants chat` shows of a colony's forge: a pull request with its conversation, checks, queue entry and what blocks
//! its merge (`/pr`), and the merge queue of a repository (`/queue`), as text for the pager.
//!
//! The views are optional and read-only. They exist while `forge` of the selected colony, else of `[cli]`, names the
//! origin of a forge, and ask it when shown, never in the background: ants works fully without a forge. Only [`Forge`]
//! knows how a forge is asked; [`anthub`] is the one implementation, which signs in with the credentials of the
//! colony's human and sends them nowhere but to the configured origin. Everything a forge says is untrusted text,
//! cleaned of control characters before it is shown ([`text::clean`]).

use anyhow::{Result, bail};
use futures::future::LocalBoxFuture;
use serde::Deserialize;

pub mod anthub;
pub mod text;

/// A forge's pull requests and merge queue, read as the signed-in human may.
pub trait Forge {
    /// The pull request `pull` names, its repository's account filled in where it was left out.
    fn pull<'a>(&'a self, pull: &'a PullRef) -> LocalBoxFuture<'a, Result<Found<PullDetails>>>;

    /// The merge queue of the repository `repo` names, front first.
    fn queue<'a>(&'a self, repo: &'a RepoRef) -> LocalBoxFuture<'a, Result<Found<Vec<QueueEntry>>>>;
}

/// What a forge answered, and the repository it answered for.
#[derive(Debug, Clone, PartialEq)]
pub struct Found<T> {
    pub account: String,
    pub repo: String,
    pub value: T,
}

/// A repository by its name, its account left out when the forge's own account is meant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoRef {
    pub account: Option<String>,
    pub name: String,
}

impl RepoRef {
    /// `ACCOUNT/REPO` or `REPO`.
    pub fn parse(text: &str) -> Result<Self> {
        let (account, name) = match text.split_once('/') {
            Some((account, name)) => (Some(account), name),
            None => (None, text),
        };
        if account.is_some_and(|a| !ants_proto::forge::is_name(a)) || !ants_proto::forge::is_name(name) {
            bail!("{text:?} is no repository: ACCOUNT/REPO or REPO, of lowercase letters, digits, - and _");
        }
        Ok(Self { account: account.map(str::to_owned), name: name.to_owned() })
    }
}

/// A pull request by its repository and number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRef {
    pub repo: RepoRef,
    pub number: u64,
}

impl PullRef {
    /// A pull request URL, `ORIGIN/ACCOUNT/REPO#N`, of the forge at `origin` alone, or `ACCOUNT/REPO#N` or
    /// `REPO#N`. The URL of any other host, GitHub's among them, is refused: the credentials go to `origin` only.
    pub fn parse(text: &str, origin: &str) -> Result<Self> {
        if text.contains("://") {
            let Some(url) = ants_proto::forge::ForgePullUrl::parse(text) else {
                bail!("{text:?} is no pull request URL of a forge: {origin}/ACCOUNT/REPO#N");
            };
            if url.origin != origin.to_ascii_lowercase() {
                bail!("{text:?} is not a pull request of the forge {origin}");
            }
            return Ok(Self { repo: RepoRef { account: Some(url.account), name: url.repo }, number: url.number });
        }
        let Some((repo, number)) = text.rsplit_once('#') else {
            bail!("{text:?} is no pull request: a URL, ACCOUNT/REPO#N or REPO#N");
        };
        let canonical = !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit());
        let Some(number) = canonical.then(|| number.parse::<u64>().ok()).flatten() else {
            bail!("{text:?} is no pull request: the number after # is above 0, with no leading zero");
        };
        Ok(Self { repo: RepoRef::parse(repo)?, number })
    }
}

// What a forge's pull request answers carry, as far as the views show them: a field the forge leaves out or adds is
// no error.

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct PullDetails {
    pub number: i64,
    pub title: String,
    pub body: String,
    pub author: String,
    /// Names, separated by spaces.
    pub reviewers: String,
    pub head: String,
    pub base: String,
    pub head_sha: String,
    /// `open`, `merged` or `closed`.
    pub state: String,
    pub draft: bool,
    pub merge_sha: String,
    pub armed: String,
    pub armed_by: String,
    pub urgent: bool,
    /// The task it is linked to, or none.
    pub task: String,
    /// The ants thread it belongs to, or none.
    pub thread: String,
    /// Unix milliseconds.
    pub created_at: i64,
    pub comments: Vec<Comment>,
    /// `queued`, `running`, `success`, `failure`, or none when nothing runs.
    pub ci: String,
    pub checks: Vec<Check>,
    pub trial_behind: i64,
    pub queue: Option<QueueEntry>,
    /// Why it cannot be merged yet.
    pub blockers: Vec<String>,
    /// What it adds to its base, newest first.
    pub commits: Vec<Commit>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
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
    /// The latest commit an approval was carried to, if any.
    pub carried_to: String,
    /// Unix milliseconds.
    pub created_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct Check {
    pub name: String,
    pub state: String,
    pub summary: String,
    pub jobs: Vec<Job>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct Job {
    pub shard: i64,
    pub state: String,
    pub summary: String,
    pub runner: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct QueueEntry {
    pub position: usize,
    pub number: i64,
    pub state: String,
    pub urgent: bool,
    pub sha: String,
    pub base: String,
    pub checks: Vec<Check>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct Commit {
    pub sha: String,
    pub subject: String,
    pub author: String,
    pub signature: Signature,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct Signature {
    /// `verified`, `unverified` or `unsigned`.
    pub state: String,
    pub signer: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: &str = "https://anthub.example";

    fn pull(text: &str) -> Result<PullRef> {
        PullRef::parse(text, ORIGIN)
    }

    #[test]
    fn a_loopback_pull_url_must_match_the_configured_origin() {
        let parse = |text| PullRef::parse(text, "http://localhost:3000");
        assert_eq!(parse("http://localhost:3000/quang/ants#7").unwrap(), parse("quang/ants#7").unwrap());
        assert_eq!(parse("ants#7").unwrap().repo.account, None);
        assert!(parse("https://localhost:3000/quang/ants#7").is_err());
        assert!(parse("http://localhost:3001/quang/ants#7").is_err());
    }

    #[test]
    fn a_pull_request_is_named_by_its_url_or_its_repository_and_number() {
        let full = PullRef { repo: RepoRef { account: Some("quang".into()), name: "ants".into() }, number: 7 };
        assert_eq!(pull("https://anthub.example/quang/ants#7").unwrap(), full);
        assert_eq!(pull("https://ANTHUB.example/quang/ants#7").unwrap(), full, "the host's case is no difference");
        assert_eq!(pull("quang/ants#7").unwrap(), full);
        let plain = PullRef { repo: RepoRef { account: None, name: "ants".into() }, number: 7 };
        assert_eq!(pull("ants#7").unwrap(), plain);
    }

    #[test]
    fn a_url_of_another_host_is_refused_so_the_credentials_go_to_the_forge_alone() {
        for url in
            ["https://github.com/quang/ants#7", "https://evil.example/quang/ants#7", "http://anthub.example/q/a#7"]
        {
            let e = pull(url).unwrap_err().to_string();
            assert!(e.contains("not a pull request of the forge") || e.contains("no pull request URL"), "{url}: {e}");
        }
    }

    #[test]
    fn a_name_that_is_no_pull_request_is_refused_with_what_is_expected() {
        for text in ["ants", "ants#", "ants#0", "ants#07", "ants#x", "#7", "Quang/ants#7", "a/b/c#7", "ants#-1"] {
            assert!(pull(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_repository_is_named_by_its_account_and_name_or_its_name() {
        assert_eq!(RepoRef::parse("quang/ants").unwrap().account.as_deref(), Some("quang"));
        assert_eq!(RepoRef::parse("ants").unwrap().account, None);
        assert!(RepoRef::parse("").is_err() && RepoRef::parse("a/").is_err() && RepoRef::parse("../x").is_err());
    }
}
