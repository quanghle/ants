//! What a bus forge puts on the bus for ants to read, in the KV bucket [`FORGE_STATE_BUCKET`] and as events on the
//! stream [`FORGE_STREAM`]: the contract of docs/design/forge-waits.md, which anthub or any other bus forge implements
//! at a pinned `ants-proto` release and the keeper of `ants signer` reads.
//!
//! - The keys ([`ForgeKey`]): `meta.<source>`, the forge's announcement of itself, `clock.<source>`, put only to read
//!   the NATS server's time off its entry, `pull.<repo>.<n>` and `run.<repo>.<run_id>`. A key names the plain
//!   repository: the bucket is the account's own, as the subjects `ants.forge.REPO.*` are.
//! - The values ([`ForgeMeta`], [`ForgePull`], [`ForgeRun`]), JSON objects. A reader ignores a field it does not know.
//! - The URLs a wait names a pull request or a check run by ([`ForgePullUrl`], [`ForgeRunUrl`]):
//!   `https://HOST/ACCOUNT/REPO#N` and `https://HOST/ACCOUNT/REPO/runs/ID`, which no GitHub or Forgejo URL is.
//! - What makes a value fit its key ([`ForgeKey::read`], [`ForgeValue::check`]): a value that does not is as good as
//!   absent to a reader, and a writer checks what it puts.
//! - The events a forge publishes on the stream [`FORGE_STREAM`] ([`ForgeEvent`], [`ForgeChange`], [`ForgeCheck`]),
//!   their subjects ([`ForgeSubject`]) and what makes an event fit its message ([`ForgeEvent::check`]).
//!
//! Every free-form text of a value (`text`, `body`, `summary`, `log_tail`, `name`, `runner`) is untrusted data to a
//! reader.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{TaskId, ThreadId, UserId};

mod event;

pub use crate::{FORGE_CONSUMER, FORGE_CURSORS_BUCKET, FORGE_EVENTS, FORGE_STATE_BUCKET, FORGE_STREAM};
pub use event::{ForgeChange, ForgeCheck, ForgeEvent, ForgeSubject};

/// Why a key or a value of the forge's state, or a URL, is not as the contract has it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ForgeError {
    #[error("{0:?} is no key of the forge's state")]
    Key(String),
    #[error("{value:?} is no {what}")]
    Segment { what: &'static str, value: String },
    #[error("{0:?} is no origin of a bus forge: an http or https scheme and a host, no path, no trailing slash")]
    Origin(String),
    #[error("{0:?} is no URL of a bus forge")]
    Url(String),
    #[error("the value does not fit its key: {0}")]
    Misfit(String),
    #[error("the value is unreadable: {0}")]
    Unreadable(String),
    #[error("{0:?} is no subject of a forge's events")]
    Subject(String),
    #[error("the event does not fit its message: {0}")]
    Event(String),
}

/// Whether `text` is a `source`: letters of either case, digits, `-` and `_`.
pub fn is_source(text: &str) -> bool {
    token(text, true)
}

/// Whether `text` names an account or a repository, or a pull request's repository in a key: lowercase letters,
/// digits, `-` and `_`.
pub fn is_name(text: &str) -> bool {
    token(text, false)
}

/// Whether `text` is the id of a check run: letters of either case, digits, `-` and `_`.
pub fn is_run_id(text: &str) -> bool {
    token(text, true)
}

fn token(text: &str, upper: bool) -> bool {
    !text.is_empty()
        && text.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b) || (upper && b.is_ascii_uppercase())
        })
}

/// Whether `origin` is the origin of a bus forge's URLs: an `http` or `https` scheme and a host, no path, no trailing
/// slash, a host of letters, digits, `-`, `.` and `:` (a port) that does not begin with `-`, `.` or `:`, and not
/// GitHub's.
pub fn origin_ok(origin: &str) -> bool {
    let host = origin.strip_prefix("https://").or_else(|| origin.strip_prefix("http://"));
    host.is_some_and(|host| {
        !host.is_empty()
            && !host.starts_with(['-', '.', ':'])
            && host.chars().all(|c| c.is_ascii_alphanumeric() || "-.:".contains(c))
            && !matches!(host.to_ascii_lowercase().as_str(), "github.com" | "www.github.com")
    })
}

fn segment(what: &'static str, text: &str, ok: fn(&str) -> bool) -> Result<String, ForgeError> {
    if ok(text) { Ok(text.to_owned()) } else { Err(ForgeError::Segment { what, value: text.to_owned() }) }
}

/// A key of the forge's state.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ForgeKey {
    /// `meta.<source>`.
    Meta { source: String },
    /// `clock.<source>`.
    Clock { source: String },
    /// `pull.<repo>.<number>`.
    Pull { repo: String, number: u64 },
    /// `run.<repo>.<run_id>`.
    Run { repo: String, run_id: String },
}

impl ForgeKey {
    pub fn meta(source: &str) -> Result<Self, ForgeError> {
        Ok(Self::Meta { source: segment("source", source, is_source)? })
    }

    pub fn clock(source: &str) -> Result<Self, ForgeError> {
        Ok(Self::Clock { source: segment("source", source, is_source)? })
    }

    /// The key of pull request `number` of the repository `repo`, which is plain: no account.
    pub fn pull(repo: &str, number: u64) -> Result<Self, ForgeError> {
        let repo = segment("repository name", repo, is_name)?;
        if number == 0 {
            return Err(ForgeError::Segment { what: "pull request number", value: number.to_string() });
        }
        Ok(Self::Pull { repo, number })
    }

    /// The key of check run `run_id` of the repository `repo`, which is plain: no account.
    pub fn run(repo: &str, run_id: &str) -> Result<Self, ForgeError> {
        Ok(Self::Run {
            repo: segment("repository name", repo, is_name)?,
            run_id: segment("run id", run_id, is_run_id)?,
        })
    }

    /// The key `key` of the bucket names.
    pub fn parse(key: &str) -> Result<Self, ForgeError> {
        let bad = || ForgeError::Key(key.to_owned());
        let mut parts = key.split('.');
        let (kind, first, rest) = (parts.next(), parts.next().ok_or_else(bad)?, parts.next());
        if parts.next().is_some() {
            return Err(bad());
        }
        match (kind, rest) {
            (Some("meta"), None) => Self::meta(first),
            (Some("clock"), None) => Self::clock(first),
            (Some("pull"), Some(number)) => {
                let canonical = !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit());
                let number = number.parse::<u64>().ok().filter(|_| canonical).ok_or_else(bad)?;
                Self::pull(first, number)
            }
            (Some("run"), Some(run_id)) => Self::run(first, run_id),
            _ => Err(bad()),
        }
    }

    /// The value `bytes` holds under the key, if it is of the form the key's kind has and fits the key. The value of a
    /// `clock` key is not read: it only has the server's time on its entry.
    pub fn read(&self, bytes: &[u8]) -> Result<ForgeValue, ForgeError> {
        fn json<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, ForgeError> {
            serde_json::from_slice(bytes).map_err(|e| ForgeError::Unreadable(e.to_string()))
        }
        let value = match self {
            Self::Meta { .. } => ForgeValue::Meta(json(bytes)?),
            Self::Clock { .. } => return Ok(ForgeValue::Clock),
            Self::Pull { .. } => ForgeValue::Pull(Box::new(json(bytes)?)),
            Self::Run { .. } => ForgeValue::Run(Box::new(json(bytes)?)),
        };
        value.check(self)?;
        Ok(value)
    }
}

impl fmt::Display for ForgeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Meta { source } => write!(f, "meta.{source}"),
            Self::Clock { source } => write!(f, "clock.{source}"),
            Self::Pull { repo, number } => write!(f, "pull.{repo}.{number}"),
            Self::Run { repo, run_id } => write!(f, "run.{repo}.{run_id}"),
        }
    }
}

impl FromStr for ForgeKey {
    type Err = ForgeError;
    fn from_str(s: &str) -> Result<Self, ForgeError> {
        Self::parse(s)
    }
}

/// What a key of the forge's state holds, as [`ForgeKey::read`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForgeValue {
    Meta(ForgeMeta),
    /// A `clock` key's value, which is not read.
    Clock,
    Pull(Box<ForgePull>),
    Run(Box<ForgeRun>),
}

impl ForgeValue {
    /// Whether the value fits `key`: of its kind, and what [`ForgeMeta::check`], [`ForgePull::check`] and
    /// [`ForgeRun::check`] say.
    pub fn check(&self, key: &ForgeKey) -> Result<(), ForgeError> {
        match (key, self) {
            (ForgeKey::Meta { source }, Self::Meta(meta)) => meta.check(source),
            (ForgeKey::Clock { .. }, Self::Clock) => Ok(()),
            (ForgeKey::Pull { repo, number }, Self::Pull(pull)) => pull.check(repo, *number),
            (ForgeKey::Run { repo, run_id }, Self::Run(run)) => run.check(repo, run_id),
            _ => Err(ForgeError::Misfit(format!("{key} holds a value of another kind"))),
        }
    }
}

/// The forge's announcement of itself under `meta.<source>`, put at each start and each time it covers more of its
/// database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeMeta {
    /// The origin of the forge's URLs: no trailing slash, `https` or `http`.
    pub base_url: String,
    /// What the state holds of the forge's database: every change committed before this time, by the NATS clock, has
    /// its keys put.
    pub covered: DateTime<Utc>,
}

impl ForgeMeta {
    /// Whether the announcement is one of source `source`: a source and an origin as the contract has them.
    pub fn check(&self, source: &str) -> Result<(), ForgeError> {
        segment("source", source, is_source)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        Ok(())
    }
}

/// How a pull request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgePullState {
    Open,
    Closed,
    Landed,
}

impl ForgePullState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Landed => "landed",
        }
    }
}

/// The `kind` of a blocker the approvals of a pull request fall short of.
pub const BLOCKER_REVIEW: &str = "review";
/// The `kind` of a blocker that the pull request conflicts with its base.
pub const BLOCKER_CONFLICT: &str = "conflict";

/// The `text` of the blocker a forge shows while it works out whether a pull request merges: a state that ends by
/// itself, whatever the pull request holds, so no one's change.
pub const BLOCKER_CHECKING: &str = "checking mergeability";

/// One thing that blocks a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeBlocker {
    /// What kind of thing it is, in the forge's words.
    pub kind: String,
    /// Whether the ant that owns the pull request is the one to act on it.
    pub act: bool,
    pub text: String,
}

impl ForgeBlocker {
    /// Whether it is a state the forge passes through ([`BLOCKER_CHECKING`]), which neither ends nor begins anything the
    /// ant acts on.
    pub fn is_transient(&self) -> bool {
        self.text.trim().eq_ignore_ascii_case(BLOCKER_CHECKING)
    }
}

/// What a review says of a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgeReviewVerdict {
    Approve,
    Changes,
    /// Any other verdict word, which a reader ignores.
    #[serde(other)]
    Other,
}

/// One review posted on a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeReview {
    pub reviewer: UserId,
    pub verdict: ForgeReviewVerdict,
    /// The commit reviewed.
    pub sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// Whether `body` is cut.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// A pull request, under `pull.<repo>.<n>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgePull {
    /// The forge's database that wrote it: the `source` of the `meta` it was written under.
    pub source: String,
    /// When the forge put it, by its own clock: no wait goes by it.
    pub at: DateTime<Utc>,
    pub base_url: String,
    /// The repository: `REPO`, or `ACCOUNT/REPO`.
    pub repo: String,
    pub pull: u64,
    /// `BASE_URL/ACCOUNT/REPO#N`.
    pub url: String,
    /// The commit at the head of the pull request.
    pub head: String,
    /// The task whose result it is, if the forge knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// The thread of the ant that owns it, if the forge knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
    pub state: ForgePullState,
    /// The commit it landed as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    pub blockers: Vec<ForgeBlocker>,
    pub reviews: Vec<ForgeReview>,
}

impl ForgePull {
    /// The pull request's `ACCOUNT/REPO`, as its URL gives it.
    pub fn name(&self) -> &str {
        let path = self.url.strip_prefix(&self.base_url).and_then(|path| path.strip_prefix('/')).unwrap_or_default();
        path.rsplit_once('#').map_or(path, |(name, _)| name)
    }

    /// The account of the pull request's URL.
    pub fn account(&self) -> &str {
        self.name().split_once('/').map_or("", |(account, _)| account)
    }

    /// Whether the value is of the pull request `number` of the repository `repo`, which is its key
    /// `pull.REPO.NUMBER`: `pull` is the number, `repo` is `REPO` or `ACCOUNT/REPO` and the URL is
    /// `BASE_URL/ACCOUNT/REPO#NUMBER`, a URL of a bus forge, over a source and an origin as the contract has them.
    pub fn check(&self, repo: &str, number: u64) -> Result<(), ForgeError> {
        ForgeKey::pull(repo, number)?;
        segment("source", &self.source, is_source)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        if self.pull != number {
            return Err(ForgeError::Misfit(format!("its number is {}, not {number}", self.pull)));
        }
        let tail = format!("#{number}");
        let name = named(&self.url, &self.base_url, &tail, repo).ok_or_else(|| ForgeError::Url(self.url.clone()))?;
        misfit_repo(&self.repo, repo, name)
    }
}

/// How a check run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgeRunState {
    Queued,
    Running,
    Success,
    Failure,
    Cancelled,
    Skipped,
}

impl ForgeRunState {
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

    /// Whether the run is over: it is neither queued nor running.
    pub fn ended(self) -> bool {
        !matches!(self, Self::Queued | Self::Running)
    }
}

/// A check run, under `run.<repo>.<run_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeRun {
    /// The forge's database that wrote it: the `source` of the `meta` it was written under.
    pub source: String,
    /// When the forge put it, by its own clock: no wait goes by it.
    pub at: DateTime<Utc>,
    pub base_url: String,
    /// The repository: `REPO`, or `ACCOUNT/REPO`.
    pub repo: String,
    pub run_id: String,
    /// `BASE_URL/ACCOUNT/REPO/runs/RUN_ID`.
    pub url: String,
    /// The pull request the run checks, if it checks one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull: Option<u64>,
    pub name: String,
    /// The commit it runs on.
    pub sha: String,
    pub state: ForgeRunState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_tail: Option<String>,
}

impl ForgeRun {
    /// The check run's `ACCOUNT/REPO`, as its URL gives it.
    pub fn name(&self) -> &str {
        let path = self.url.strip_prefix(&self.base_url).and_then(|path| path.strip_prefix('/')).unwrap_or_default();
        path.rsplit_once("/runs/").map_or(path, |(name, _)| name)
    }

    /// The account of the check run's URL.
    pub fn account(&self) -> &str {
        self.name().split_once('/').map_or("", |(account, _)| account)
    }

    /// Whether the value is of the check run `run_id` of the repository `repo`, which is its key
    /// `run.REPO.RUN_ID`: `run_id` is the id, `repo` is `REPO` or `ACCOUNT/REPO` and the URL is
    /// `BASE_URL/ACCOUNT/REPO/runs/RUN_ID`, over a source and an origin as the contract has them.
    pub fn check(&self, repo: &str, run_id: &str) -> Result<(), ForgeError> {
        ForgeKey::run(repo, run_id)?;
        segment("source", &self.source, is_source)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        if self.run_id != run_id {
            return Err(ForgeError::Misfit(format!("its run id is {:?}, not {run_id:?}", self.run_id)));
        }
        let tail = format!("/runs/{run_id}");
        let name = named(&self.url, &self.base_url, &tail, repo).ok_or_else(|| ForgeError::Url(self.url.clone()))?;
        misfit_repo(&self.repo, repo, name)
    }
}

/// `ACCOUNT/REPO` as `url` names it after `base_url` and before `tail`, if the account is a name and the repository is
/// `repo`.
fn named<'a>(url: &'a str, base_url: &str, tail: &str, repo: &str) -> Option<&'a str> {
    let name = url.strip_prefix(base_url)?.strip_prefix('/')?.strip_suffix(tail)?;
    let (account, last) = name.split_once('/')?;
    (is_name(account) && last == repo).then_some(name)
}

fn misfit_repo(value: &str, repo: &str, name: &str) -> Result<(), ForgeError> {
    if value == repo || value == name {
        Ok(())
    } else {
        Err(ForgeError::Misfit(format!("its repository is {value:?}, not {repo:?} or {name:?}")))
    }
}

/// The origin of `url`, its scheme and host lowercased, and what follows the host's slash.
fn split(url: &str) -> Option<(String, &str)> {
    let (scheme, rest) = url.trim().split_once("://")?;
    let (host, path) = rest.split_once('/')?;
    let origin = format!("{}://{}", scheme.to_ascii_lowercase(), host.to_ascii_lowercase());
    origin_ok(&origin).then_some((origin, path))
}

/// The pull request of a bus forge a wait names by its URL, `https://HOST/ACCOUNT/REPO#N`: `http` or `https`, an
/// account and a repository that are names, a number above zero with no leading zero. The URL of a pull request of GitHub or Forgejo is
/// none, nor is one with the account left out, `https://HOST/REPO#N`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ForgePullUrl {
    /// `scheme://host`, both lowercased.
    pub origin: String,
    pub account: String,
    pub repo: String,
    pub number: u64,
}

impl ForgePullUrl {
    pub fn parse(url: &str) -> Option<Self> {
        let (origin, path) = split(url)?;
        let (name, number) = path.split_once('#')?;
        let (account, repo) = name.split_once('/')?;
        let canonical = !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit());
        let number = canonical.then(|| number.parse::<u64>().ok()).flatten()?;
        let ok = is_name(account) && is_name(repo) && number > 0;
        ok.then(|| Self { origin, account: account.to_owned(), repo: repo.to_owned(), number })
    }

    /// Its key in the forge's state: `pull.REPO.N`, the account left out as the bucket is the account's own.
    pub fn key(&self) -> ForgeKey {
        ForgeKey::Pull { repo: self.repo.clone(), number: self.number }
    }
}

impl fmt::Display for ForgePullUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}#{}", self.origin, self.account, self.repo, self.number)
    }
}

/// The check run of a bus forge a wait names by its URL, `https://HOST/ACCOUNT/REPO/runs/ID`: `http` or `https`, an
/// account and a repository that are names, an id of letters of either case, digits, `-` and `_`. The URL of a check
/// run of GitHub or Forgejo is none, nor is one with the account left out, `https://HOST/REPO/runs/ID`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ForgeRunUrl {
    /// `scheme://host`, both lowercased.
    pub origin: String,
    pub account: String,
    pub repo: String,
    pub run_id: String,
}

impl ForgeRunUrl {
    pub fn parse(url: &str) -> Option<Self> {
        let (origin, path) = split(url)?;
        let mut parts = path.split('/');
        let (account, repo, runs, run_id) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        let ok = runs == "runs" && parts.next().is_none() && is_name(account) && is_name(repo) && is_run_id(run_id);
        ok.then(|| Self { origin, account: account.to_owned(), repo: repo.to_owned(), run_id: run_id.to_owned() })
    }

    /// Its key in the forge's state: `run.REPO.ID`, the account left out as the bucket is the account's own.
    pub fn key(&self) -> ForgeKey {
        ForgeKey::Run { repo: self.repo.clone(), run_id: self.run_id.clone() }
    }
}

impl fmt::Display for ForgeRunUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}/runs/{}", self.origin, self.account, self.repo, self.run_id)
    }
}

#[cfg(test)]
mod tests {
    //! The forge's keys and URLs name the repository and the account as the contract has them, and a value is read
    //! only under a key it fits.

    use super::*;

    const BASE: &str = "https://hub.example";

    fn at() -> DateTime<Utc> {
        "2026-12-10T09:00:00Z".parse().unwrap()
    }

    fn pull(repo: &str, url: &str) -> ForgePull {
        ForgePull {
            source: "S-1".to_owned(),
            at: at(),
            base_url: BASE.to_owned(),
            repo: repo.to_owned(),
            pull: 7,
            url: url.to_owned(),
            head: "abc1234".to_owned(),
            task: None,
            thread: None,
            state: ForgePullState::Open,
            merge_sha: None,
            blockers: Vec::new(),
            reviews: Vec::new(),
        }
    }

    fn run(repo: &str, url: &str) -> ForgeRun {
        ForgeRun {
            source: "S-1".to_owned(),
            at: at(),
            base_url: BASE.to_owned(),
            repo: repo.to_owned(),
            run_id: "R-1".to_owned(),
            url: url.to_owned(),
            pull: None,
            name: "test".to_owned(),
            sha: "abc1234".to_owned(),
            state: ForgeRunState::Running,
            runner: None,
            summary: None,
            log_tail: None,
        }
    }

    #[test]
    fn keys_are_built_and_parsed_back() {
        for (key, text) in [
            (ForgeKey::meta("S-1").unwrap(), "meta.S-1"),
            (ForgeKey::clock("s_2").unwrap(), "clock.s_2"),
            (ForgeKey::pull("ants", 7).unwrap(), "pull.ants.7"),
            (ForgeKey::run("ants", "R-1").unwrap(), "run.ants.R-1"),
        ] {
            assert_eq!(key.to_string(), text);
            assert_eq!(ForgeKey::parse(text).unwrap(), key);
            assert_eq!(text.parse::<ForgeKey>().unwrap(), key);
        }
    }

    #[test]
    fn a_key_of_another_form_is_refused() {
        for key in [
            "",
            "meta",
            "meta.",
            "meta.a.b",
            "clock.a b",
            "pull.ants",
            "pull.ants.0",
            "pull.ants.07",
            "pull.ants.+7",
            "pull.ants.7.8",
            "pull.Ants.7",
            "pull.quang/ants.7",
            "run.ants",
            "run.ants.R.1",
            "run.Ants.R-1",
            "other.ants.7",
        ] {
            assert!(ForgeKey::parse(key).is_err(), "{key:?}");
        }
        assert!(ForgeKey::pull("ants", 0).is_err());
        assert!(ForgeKey::run("ants", "").is_err());
    }

    #[test]
    fn a_pull_request_url_is_account_qualified() {
        let url = ForgePullUrl::parse("HTTPS://Hub.Example/quang/ants#7").unwrap();
        assert_eq!(
            url,
            ForgePullUrl { origin: BASE.to_owned(), account: "quang".to_owned(), repo: "ants".to_owned(), number: 7 }
        );
        assert_eq!(url.to_string(), "https://hub.example/quang/ants#7");
        assert_eq!(url.key().to_string(), "pull.ants.7");
        assert!(ForgePullUrl::parse("http://localhost:3000/a/b#1").is_some());
        for url in [
            "https://hub.example/ants#7",
            "https://hub.example/quang/ants",
            "https://hub.example/quang/ants#0",
            "https://hub.example/quang/ants#07",
            "https://hub.example/quang/ants#07x",
            "https://hub.example/quang/ants#+7",
            "https://hub.example/quang/ants/pulls/7",
            "https://hub.example/quang//ants#7",
            "https://hub.example//ants#7",
            "https://hub.example/quang/ants/x#7",
            "https://hub.example/Quang/ants#7",
            "https://hub.example/quang/ants.git#7",
            "https://github.com/quang/ants#7",
            "https://www.github.com/quang/ants#7",
            "https://github.com/quang/ants/pull/7",
            "https://user@hub.example/quang/ants#7",
            "ftp://hub.example/quang/ants#7",
            "hub.example/quang/ants#7",
        ] {
            assert_eq!(ForgePullUrl::parse(url), None, "{url}");
        }
    }

    #[test]
    fn a_check_run_url_is_account_qualified() {
        let url = ForgeRunUrl::parse("https://hub.example/quang/ants/runs/R-1").unwrap();
        assert_eq!(url.to_string(), "https://hub.example/quang/ants/runs/R-1");
        assert_eq!(url.key().to_string(), "run.ants.R-1");
        for url in [
            "https://hub.example/ants/runs/R-1",
            "https://hub.example/quang/ants/runs/",
            "https://hub.example/quang/ants/runs/R-1/x",
            "https://hub.example/quang/ants/actions/runs/1",
            "https://hub.example/quang/ants/runs/R.1",
            "https://github.com/quang/ants/runs/1",
            "https://www.github.com/quang/ants/runs/1",
        ] {
            assert_eq!(ForgeRunUrl::parse(url), None, "{url}");
        }
    }

    #[test]
    fn a_pull_request_is_read_under_the_key_it_fits() {
        let key = ForgeKey::pull("ants", 7).unwrap();
        for repo in ["ants", "quang/ants"] {
            let value = pull(repo, "https://hub.example/quang/ants#7");
            let read = key.read(&serde_json::to_vec(&value).unwrap()).unwrap();
            let ForgeValue::Pull(read) = read else { panic!("not a pull request") };
            assert_eq!((read.name(), read.account()), ("quang/ants", "quang"));
        }
        for (repo, url) in [
            ("quang/ants", "https://hub.example/ants#7"),
            ("quang/ants", "https://hub.example/quang/tools#7"),
            ("quang/ants", "https://hub.example/quang/ants#8"),
            ("quang/tools", "https://hub.example/quang/ants#7"),
            ("quang/ants", "https://other.example/quang/ants#7"),
        ] {
            assert!(pull(repo, url).check("ants", 7).is_err(), "{repo} {url}");
        }
        assert!(pull("ants", "https://hub.example/quang/ants#7").check("ants", 8).is_err());
        assert!(pull("ants", "https://hub.example/quang/ants#7").check("tools", 7).is_err());
        let mut bad = pull("ants", "https://hub.example/quang/ants#7");
        bad.source = "a.b".to_owned();
        assert!(bad.check("ants", 7).is_err());
        bad = pull("ants", "https://hub.example/quang/ants#7");
        bad.base_url = "https://hub.example/".to_owned();
        bad.url = "https://hub.example//quang/ants#7".to_owned();
        assert!(bad.check("ants", 7).is_err(), "a base URL has no trailing slash");
    }

    #[test]
    fn a_check_run_is_read_under_the_key_it_fits() {
        let key = ForgeKey::run("ants", "R-1").unwrap();
        let value = run("quang/ants", "https://hub.example/quang/ants/runs/R-1");
        let ForgeValue::Run(read) = key.read(&serde_json::to_vec(&value).unwrap()).unwrap() else { panic!() };
        assert_eq!((read.name(), read.account()), ("quang/ants", "quang"));
        for (repo, url) in [
            ("quang/ants", "https://hub.example/ants/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/tools/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/ants/runs/R-2"),
        ] {
            assert!(run(repo, url).check("ants", "R-1").is_err(), "{repo} {url}");
        }
    }

    #[test]
    fn a_value_of_another_kind_than_its_key_is_refused() {
        let meta = serde_json::json!({ "base_url": BASE, "covered": "2026-12-10T09:00:00Z" });
        let bytes = serde_json::to_vec(&meta).unwrap();
        assert!(matches!(ForgeKey::meta("S-1").unwrap().read(&bytes), Ok(ForgeValue::Meta(_))));
        assert!(matches!(ForgeKey::pull("ants", 7).unwrap().read(&bytes), Err(ForgeError::Unreadable(_))));
        assert!(matches!(ForgeKey::clock("S-1").unwrap().read(b"anything"), Ok(ForgeValue::Clock)));
        assert!(ForgeValue::Clock.check(&ForgeKey::meta("S-1").unwrap()).is_err());
    }

    #[test]
    fn an_announcement_names_an_origin_of_a_bus_forge() {
        let meta = |base_url: &str| ForgeMeta { base_url: base_url.to_owned(), covered: at() };
        assert!(meta(BASE).check("S-1").is_ok());
        assert!(meta("http://localhost:3000").check("S-1").is_ok());
        for origin in [
            "",
            "hub.example",
            "https://hub.example/",
            "https://hub.example/x",
            "https://github.com",
            "https://",
            "https://hub$(x).example",
            "https://-hub.example",
            "ftp://x",
        ] {
            assert!(meta(origin).check("S-1").is_err(), "{origin:?}");
        }
        assert!(meta(BASE).check("a.b").is_err());
    }

    #[test]
    fn an_unknown_field_is_ignored_and_an_unknown_verdict_is_other() {
        let json = r#"{"reviewer":"rauru","verdict":"comment","sha":"abc","at":"2026-12-10T09:00:00Z","extra":1}"#;
        let review: ForgeReview = serde_json::from_str(json).unwrap();
        assert_eq!(review.verdict, ForgeReviewVerdict::Other);
        assert!(!review.truncated);
    }
}
