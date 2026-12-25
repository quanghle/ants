//! What a bus forge puts on the bus for ants to read, in the KV bucket [`FORGE_STATE_BUCKET`] and as events on the
//! stream [`FORGE_STREAM`]: the contract of docs/design/forge-waits.md, which anthub or any other bus forge implements
//! at a pinned `ants-proto` release and the keeper of `ants signer` reads.
//!
//! - The keys ([`ForgeKey`]): `rename.<old>`, an account rename, `meta.<source>`, the forge's announcement of itself,
//!   `clock.<source>`, put only to read
//!   the NATS server's time off its entry, `pull.<account>.<repo>.<n>` and `run.<account>.<repo>.<run_id>`. A key names
//!   the account and the repository, as the subjects `ants.forge.<account>.<repo>.*` do: the bucket is the bus's,
//!   shared by the accounts of the forge. The owner account also has `ci_recurrence.<account>.<repo>`.
//! - The values ([`ForgeRename`], [`ForgeMeta`], [`ForgePull`], [`ForgeRun`], [`ForgeCiRecurrence`]), JSON objects. A reader ignores a field it does not know.
//! - The URLs a wait names a pull request or a check run by ([`ForgePullUrl`], [`ForgeRunUrl`]):
//!   `https://HOST/ACCOUNT/REPO#N` and `https://HOST/ACCOUNT/REPO/runs/ID`, which no GitHub or Forgejo URL is.
//! - What makes a value fit its key ([`ForgeKey::read`], [`ForgeValue::check`]): a value that does not is as good as
//!   absent to a reader, and a writer checks what it puts.
//! - The events a forge publishes on the stream [`FORGE_STREAM`] ([`ForgeEvent`], [`ForgeChange`], [`ForgeCheck`]),
//!   their subjects ([`ForgeSubject`]) and what makes an event fit its message ([`ForgeEvent::check`]).
//! - Who made a change ([`ForgeMember`]): `<account>/<member>`, the account of the bus the member belongs to and the
//!   member's user id there.
//!
//! Every free-form text of a value (`text`, `body`, `summary`, `log_tail`, `name`, `runner`) is untrusted data to a
//! reader.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{Error, TaskId, ThreadId, UserId};

mod event;
mod recurrence;

pub use crate::{FORGE_CONSUMER, FORGE_CURSORS_BUCKET, FORGE_EVENTS, FORGE_STATE_BUCKET, FORGE_STREAM};
pub use event::{ForgeChange, ForgeCheck, ForgeEvent, ForgeSubject};
pub use recurrence::*;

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

/// A member of an account of the bus, as a forge names who made a change: `<account>/<member>`, the account a name as
/// [`is_name`] has it and the member a [`UserId`]. There is no bare form: a forge leaves out the actor of what a server
/// did, rather than name one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct ForgeMember {
    account: String,
    member: UserId,
}

impl ForgeMember {
    pub fn new(account: &str, member: UserId) -> Result<Self, ForgeError> {
        Ok(Self { account: segment("account", account, is_name)?, member })
    }

    /// The account of the bus the member belongs to.
    pub fn account(&self) -> &str {
        &self.account
    }

    /// The member's user id in its account.
    pub fn member(&self) -> &UserId {
        &self.member
    }

    /// The member's user id, if the member belongs to `account`: a reader of the account's bus knows no other member
    /// than its own, whatever name another account's has.
    pub fn local_if(&self, account: &str) -> Option<&UserId> {
        (self.account == account).then_some(&self.member)
    }
}

impl FromStr for ForgeMember {
    type Err = ForgeError;
    fn from_str(s: &str) -> Result<Self, ForgeError> {
        let bad = || ForgeError::Segment { what: "forge member", value: s.to_owned() };
        let (account, member) = s.split_once('/').ok_or_else(bad)?;
        let member = member.parse::<UserId>().map_err(|_: Error| bad())?;
        Self::new(account, member).map_err(|_| bad())
    }
}

impl TryFrom<String> for ForgeMember {
    type Error = ForgeError;
    fn try_from(s: String) -> Result<Self, ForgeError> {
        s.parse()
    }
}

impl From<ForgeMember> for String {
    fn from(member: ForgeMember) -> String {
        member.to_string()
    }
}

impl fmt::Display for ForgeMember {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.account, self.member)
    }
}

/// A key of the forge's state.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ForgeKey {
    /// `meta.<source>`.
    Meta { source: String },
    /// `rename.<old>`.
    Rename { old: String },
    /// `clock.<source>`.
    Clock { source: String },
    /// `pull.<account>.<repo>.<number>`.
    Pull { account: String, repo: String, number: u64 },
    /// `run.<account>.<repo>.<run_id>`.
    Run { account: String, repo: String, run_id: String },
    /// `ci_recurrence.<account>.<repo>`.
    CiRecurrence { account: String, repo: String },
}

impl ForgeKey {
    pub fn rename(old: &str) -> Result<Self, ForgeError> {
        Ok(Self::Rename { old: segment("old", old, is_name)? })
    }

    pub fn meta(source: &str) -> Result<Self, ForgeError> {
        Ok(Self::Meta { source: segment("source", source, is_source)? })
    }

    pub fn clock(source: &str) -> Result<Self, ForgeError> {
        Ok(Self::Clock { source: segment("source", source, is_source)? })
    }

    /// The key of pull request `number` of the repository `account`/`repo`.
    pub fn pull(account: &str, repo: &str, number: u64) -> Result<Self, ForgeError> {
        let account = segment("account", account, is_name)?;
        let repo = segment("repository name", repo, is_name)?;
        if number == 0 {
            return Err(ForgeError::Segment { what: "pull request number", value: number.to_string() });
        }
        Ok(Self::Pull { account, repo, number })
    }

    /// The key of check run `run_id` of the repository `account`/`repo`.
    pub fn run(account: &str, repo: &str, run_id: &str) -> Result<Self, ForgeError> {
        Ok(Self::Run {
            account: segment("account", account, is_name)?,
            repo: segment("repository name", repo, is_name)?,
            run_id: segment("run id", run_id, is_run_id)?,
        })
    }

    /// The owner-account key of a repository's CI recurrence snapshot.
    pub fn ci_recurrence(account: &str, repo: &str) -> Result<Self, ForgeError> {
        Ok(Self::CiRecurrence {
            account: segment("account", account, is_name)?,
            repo: segment("repository name", repo, is_name)?,
        })
    }

    /// The key `key` of the bucket names.
    pub fn parse(key: &str) -> Result<Self, ForgeError> {
        let bad = || ForgeError::Key(key.to_owned());
        let parts: Vec<&str> = key.split('.').collect();
        match parts[..] {
            ["rename", old] => Self::rename(old),
            ["meta", source] => Self::meta(source),
            ["clock", source] => Self::clock(source),
            ["pull", account, repo, number] => {
                let canonical = !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit());
                let number = number.parse::<u64>().ok().filter(|_| canonical).ok_or_else(bad)?;
                Self::pull(account, repo, number)
            }
            ["ci_recurrence", account, repo] => Self::ci_recurrence(account, repo),
            ["run", account, repo, run_id] => Self::run(account, repo, run_id),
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
            Self::Rename { .. } => ForgeValue::Rename(json(bytes)?),
            Self::Meta { .. } => ForgeValue::Meta(json(bytes)?),
            Self::Clock { .. } => return Ok(ForgeValue::Clock),
            Self::Pull { .. } => ForgeValue::Pull(Box::new(json(bytes)?)),
            Self::Run { .. } => ForgeValue::Run(Box::new(json(bytes)?)),
            Self::CiRecurrence { .. } => {
                if bytes.len() > CI_RECURRENCE_MAX_BYTES {
                    return Err(ForgeError::Unreadable("CI recurrence snapshot exceeds 128 KiB".into()));
                }
                ForgeValue::CiRecurrence(Box::new(json(bytes)?))
            }
        };
        value.check(self)?;
        Ok(value)
    }
}

impl fmt::Display for ForgeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rename { old } => write!(f, "rename.{old}"),
            Self::Meta { source } => write!(f, "meta.{source}"),
            Self::Clock { source } => write!(f, "clock.{source}"),
            Self::Pull { account, repo, number } => write!(f, "pull.{account}.{repo}.{number}"),
            Self::Run { account, repo, run_id } => write!(f, "run.{account}.{repo}.{run_id}"),
            Self::CiRecurrence { account, repo } => write!(f, "ci_recurrence.{account}.{repo}"),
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
    Rename(ForgeRename),
    Meta(ForgeMeta),
    /// A `clock` key's value, which is not read.
    Clock,
    Pull(Box<ForgePull>),
    Run(Box<ForgeRun>),
    CiRecurrence(Box<ForgeCiRecurrence>),
}

impl ForgeValue {
    /// Whether the value fits `key`: of its kind, and what [`ForgeMeta::check`], [`ForgeRename::check`],
    /// [`ForgePull::check`] and [`ForgeRun::check`] say.
    pub fn check(&self, key: &ForgeKey) -> Result<(), ForgeError> {
        match (key, self) {
            (ForgeKey::Rename { old }, Self::Rename(rename)) => rename.check(old),
            (ForgeKey::Meta { source }, Self::Meta(meta)) => meta.check(source),
            (ForgeKey::Clock { .. }, Self::Clock) => Ok(()),
            (ForgeKey::Pull { account, repo, number }, Self::Pull(pull)) => pull.check(account, repo, *number),
            (ForgeKey::Run { account, repo, run_id }, Self::Run(run)) => run.check(account, repo, run_id),
            (ForgeKey::CiRecurrence { account, repo }, Self::CiRecurrence(snapshot)) => snapshot.check(account, repo),
            _ => Err(ForgeError::Misfit(format!("{key} holds a value of another kind"))),
        }
    }
}

/// A change of account handle under `rename.<old>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeRename {
    pub source: String,
    pub old: String,
    pub new: String,
}

impl ForgeRename {
    pub fn check(&self, old: &str) -> Result<(), ForgeError> {
        segment("source", &self.source, is_source)?;
        segment("old", &self.old, is_name)?;
        segment("new", &self.new, is_name)?;
        if self.old != old || self.old == self.new {
            return Err(ForgeError::Misfit(format!(
                "invalid rename from {} to {} under rename.{old}",
                self.old, self.new
            )));
        }
        Ok(())
    }
}

/// The forge's announcement of itself under `meta.<source>`, put at each start and each time it covers more of its
/// database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeMeta {
    /// The origin of the forge's URLs: no trailing slash, `https` or `http`.
    pub base_url: String,
    /// What the state holds of the forge's database: every change committed before this time, by the NATS clock, has
    /// its keys put.
    pub covered: DateTime<Utc>,
    /// The account of the bus the forge serves: a [`ForgeMember`] of it is a user of the bus's own.
    pub account: String,
    /// What the state holds of the boards of the accounts the forge serves besides its own, when the forge says: every
    /// change of theirs committed before this time has its keys put.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boards_covered: Option<DateTime<Utc>>,
    /// The supported CI recurrence schema and its active collector generation.
    #[serde(default, deserialize_with = "recurrence::capability", skip_serializing_if = "Option::is_none")]
    pub ci_recurrence: Option<ForgeCiCapability>,
}

impl ForgeMeta {
    /// Whether the announcement is one of source `source`: a source and an origin as the contract has them.
    pub fn check(&self, source: &str) -> Result<(), ForgeError> {
        segment("source", source, is_source)?;
        segment("account", &self.account, is_name)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        Ok(())
    }
}

/// How a pull request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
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
/// The `kind` of a blocker of a required check: failure, cancellation and a stopped check needing a manual rerun are
/// actionable; queued, running and transient retries are not.
pub const BLOCKER_CHECK: &str = "check";

/// The `text` of the blocker a forge shows while it works out whether a pull request merges: a state that ends by
/// itself, whatever the pull request holds, so no one's change.
pub const BLOCKER_CHECKING: &str = "checking mergeability";

/// One thing that blocks a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeBlocker {
    /// What kind of thing it is, in the forge's words.
    pub kind: String,
    /// Whether the ant that owns the pull request is the one to act on it. A terminal stopped required check is
    /// actionable even when the forge leaves this false.
    pub act: bool,
    pub text: String,
    /// The forge's untrusted explanation, carried in the same value as the blocker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl ForgeBlocker {
    /// Whether this is a required trial check that stopped and needs a manual rerun. Anthub currently leaves `act`
    /// false for it.
    pub fn is_stopped_check(&self) -> bool {
        self.kind == BLOCKER_CHECK && self.text.ends_with(" is stopped")
    }

    /// Whether the ant acts on it, including a stopped required check from a forge that did not flag it.
    pub fn actionable(&self) -> bool {
        self.act || self.is_stopped_check()
    }

    /// Whether it is a state the forge passes through ([`BLOCKER_CHECKING`]), which neither ends nor begins anything the
    /// ant acts on.
    pub fn is_transient(&self) -> bool {
        self.text.trim().eq_ignore_ascii_case(BLOCKER_CHECKING)
    }
}

/// What a review says of a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeReviewVerdict {
    Approve,
    Changes,
    /// Any other verdict word, which a reader ignores.
    #[serde(other)]
    Other,
}

/// One review posted on a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeReview {
    pub reviewer: ForgeMember,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeEligibility {
    Eligible,
    Ineligible,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeArm {
    Queued,
    Armed,
    Unarmed,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeUnarmedReason {
    Cancelled,
    HumanAuthor,
    AutoArmOff,
    PredatesAutoArm,
    Disarmed,
    #[serde(other)]
    Unknown,
}

/// Current merge gates and queue status, independent of review and wait judgments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeMergeReadiness {
    pub eligibility: ForgeEligibility,
    pub arm: ForgeArm,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unarmed_reason: Option<ForgeUnarmedReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode: Option<ForgeEpisode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeEpisode {
    pub id: String,
    pub head: String,
    /// NATS clock anchor. Omission makes no claim about elapsed time.
    #[serde(default, deserialize_with = "episode_since", skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
}

fn episode_since<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<DateTime<Utc>>, D::Error> {
    use serde::de::Error;
    let raw = String::deserialize(d)?;
    let at = DateTime::parse_from_rfc3339(&raw).map_err(D::Error::custom)?;
    if at.offset().local_minus_utc() != 0 || raw.ends_with("-00:00") {
        return Err(D::Error::custom("expected UTC"));
    }
    Ok(Some(at.to_utc()))
}

// Consume the whole optional value before decoding so a bad field cannot poison the pull.
fn decode_readiness<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Box<ForgeMergeReadiness>>, D::Error> {
    let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw.get()) else { return Ok(None) };
    if !value["eligibility"].is_string()
        || !value["arm"].is_string()
        || value.get("episode").is_some_and(|v| !v.is_object())
        || value.get("unarmed_reason").is_some_and(|v| !v.is_string())
    {
        return Ok(None);
    }
    Ok(serde_json::from_value(value).ok())
}

/// Provider-owned approval evidence at the current revision; omitted facts say nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeReviewStatus {
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_blocked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes_requested: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_approval: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_only: Option<bool>,
}

fn decode_review_status<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<ForgeReviewStatus>, D::Error> {
    let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw.get()) else { return Ok(None) };
    if value.is_null() {
        return Ok(None);
    }
    if !value.is_object() || !value["head"].is_string() {
        return Ok(None);
    }
    for key in ["draft", "approval_blocked", "approved", "changes_requested", "lost_approval", "approval_only"] {
        if value.get(key).is_some_and(|v| !v.is_boolean() && !v.is_null()) {
            return Ok(None);
        }
    }
    Ok(serde_json::from_value(value).ok())
}

/// A pull request, under `pull.<account>.<repo>.<n>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgePull {
    /// The forge's database that wrote it: the `source` of the `meta` it was written under.
    pub source: String,
    /// When the forge put it, by its own clock: no wait goes by it.
    pub at: DateTime<Utc>,
    pub base_url: String,
    /// The repository: `ACCOUNT/REPO`.
    pub repo: String,
    pub pull: u64,
    /// `BASE_URL/ACCOUNT/REPO#N`.
    pub url: String,
    /// The commit at the head of the pull request.
    pub head: String,
    /// The pull request author, when known, possibly from another account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_member: Option<ForgeMember>,
    /// The member who pushed this head, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pusher: Option<ForgeMember>,
    /// The task whose result it is, if the forge knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// The thread of the ant that owns it, if the forge knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
    pub state: ForgePullState,
    /// The required parent of a stacked pull, when the forge supplies it; a URL or `#N` on this repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// The commit it landed as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    /// Raw projection. Use [Self::readiness] for evidence.
    #[serde(default, deserialize_with = "decode_readiness", skip_serializing_if = "Option::is_none")]
    pub merge_readiness: Option<Box<ForgeMergeReadiness>>,
    /// Provider-owned approval evidence, isolated from the rest of the pull if malformed.
    #[serde(default, deserialize_with = "decode_review_status", skip_serializing_if = "Option::is_none")]
    pub review_status: Option<ForgeReviewStatus>,
    pub blockers: Vec<ForgeBlocker>,
    /// The latest effective verdict of each reviewer, uncut; dismissed verdicts are absent. An open pull's
    /// `changes` entry blocks until that reviewer's next verdict or dismissal, whatever its `sha`.
    pub reviews: Vec<ForgeReview>,
}

/// The safe, minimal stack evidence a signer may return to a task reader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResultPull {
    pub url: String,
    pub state: ForgePullState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict: Option<String>,
}

/// Stack evidence from the active forge, or why it cannot be judged.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResultStackEvidence {
    pub pulls: Vec<ResultPull>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unknown: Option<String>,
}

impl ForgePull {
    /// Approval evidence for this exact full head, independently of merge readiness.
    pub fn review_status(&self) -> Option<&ForgeReviewStatus> {
        let status = self.review_status.as_ref()?;
        let full = |head: &str| matches!(head.len(), 40 | 64) && crate::is_commit_sha(head);
        (full(&self.head) && full(&status.head) && self.head.eq_ignore_ascii_case(&status.head)).then_some(status)
    }

    /// Structurally usable evidence for an open pull. Unknown values provide no evidence for their field.
    /// Source, visibility, freshness and coverage remain caller checks.
    pub fn readiness(&self) -> Option<&ForgeMergeReadiness> {
        let r = self.merge_readiness.as_deref()?;
        if self.state != ForgePullState::Open
            || self.head.is_empty()
            || (r.unarmed_reason.is_some() && r.arm != ForgeArm::Unarmed)
            || r.episode.as_ref().is_some_and(|e| {
                r.eligibility != ForgeEligibility::Eligible
                    || r.arm != ForgeArm::Unarmed
                    || e.id.is_empty()
                    || e.id.chars().any(char::is_control)
                    || e.head != self.head
            })
        {
            return None;
        }
        Some(r)
    }

    /// The pull request's `ACCOUNT/REPO`, as its URL gives it.
    pub fn name(&self) -> &str {
        let path = self.url.strip_prefix(&self.base_url).and_then(|path| path.strip_prefix('/')).unwrap_or_default();
        path.rsplit_once('#').map_or(path, |(name, _)| name)
    }

    /// The account of the pull request's URL.
    pub fn account(&self) -> &str {
        self.name().split_once('/').map_or("", |(account, _)| account)
    }

    /// Whether the value is of the pull request `number` of the repository `account`/`repo`, which is its key
    /// `pull.ACCOUNT.REPO.NUMBER`: `pull` is the number, `repo` is `ACCOUNT/REPO` and the URL is
    /// `BASE_URL/ACCOUNT/REPO#NUMBER`, a URL of a bus forge, over a source and an origin as the contract has them.
    pub fn check(&self, account: &str, repo: &str, number: u64) -> Result<(), ForgeError> {
        ForgeKey::pull(account, repo, number)?;
        segment("source", &self.source, is_source)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        if self.pull != number {
            return Err(ForgeError::Misfit(format!("its number is {}, not {number}", self.pull)));
        }
        let tail = format!("#{number}");
        named(&self.url, &self.base_url, &tail, account, repo).ok_or_else(|| ForgeError::Url(self.url.clone()))?;
        misfit_repo(&self.repo, account, repo)
    }
}

/// How a check run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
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

/// A check run, under `run.<account>.<repo>.<run_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeRun {
    /// The forge's database that wrote it: the `source` of the `meta` it was written under.
    pub source: String,
    /// When the forge put it, by its own clock: no wait goes by it.
    pub at: DateTime<Utc>,
    pub base_url: String,
    /// The repository: `ACCOUNT/REPO`.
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

    /// Whether the value is of the check run `run_id` of the repository `account`/`repo`, which is its key
    /// `run.ACCOUNT.REPO.RUN_ID`: `run_id` is the id, `repo` is `ACCOUNT/REPO` and the URL is
    /// `BASE_URL/ACCOUNT/REPO/runs/RUN_ID`, over a source and an origin as the contract has them.
    pub fn check(&self, account: &str, repo: &str, run_id: &str) -> Result<(), ForgeError> {
        ForgeKey::run(account, repo, run_id)?;
        segment("source", &self.source, is_source)?;
        if !origin_ok(&self.base_url) {
            return Err(ForgeError::Origin(self.base_url.clone()));
        }
        if self.run_id != run_id {
            return Err(ForgeError::Misfit(format!("its run id is {:?}, not {run_id:?}", self.run_id)));
        }
        let tail = format!("/runs/{run_id}");
        named(&self.url, &self.base_url, &tail, account, repo).ok_or_else(|| ForgeError::Url(self.url.clone()))?;
        misfit_repo(&self.repo, account, repo)
    }
}

/// Whether `url` is `base_url`, `/ACCOUNT/REPO` and `tail`: the account and the repository the key names.
fn named(url: &str, base_url: &str, tail: &str, account: &str, repo: &str) -> Option<()> {
    let name = url.strip_prefix(base_url)?.strip_prefix('/')?.strip_suffix(tail)?;
    (name.split_once('/') == Some((account, repo))).then_some(())
}

fn misfit_repo(value: &str, account: &str, repo: &str) -> Result<(), ForgeError> {
    let name = format!("{account}/{repo}");
    if value == name { Ok(()) } else { Err(ForgeError::Misfit(format!("its repository is {value:?}, not {name:?}"))) }
}

/// The origin of `url`, its scheme and host lowercased, and what follows the host's slash.
fn split(url: &str) -> Option<(String, &str)> {
    let (scheme, rest) = url.trim().split_once("://")?;
    let (host, path) = rest.split_once('/')?;
    let origin = format!("{}://{}", scheme.to_ascii_lowercase(), host.to_ascii_lowercase());
    origin_ok(&origin).then_some((origin, path))
}

/// A GitHub or Forgejo pull request page, independent of tabs, queries and fragments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullPage {
    pub github: bool,
    pub origin: String,
    pub repo: String,
    pub number: u64,
}

impl PullPage {
    pub fn parse(url: &str) -> Option<Self> {
        let (scheme, rest) = url.trim().split_once("://")?;
        if !matches!(scheme, "https" | "http") {
            return None;
        }
        let path = rest.split(['?', '#']).next()?;
        let mut parts = path.split('/');
        let host = parts.next()?.to_ascii_lowercase();
        let host_ok = !host.is_empty()
            && !host.starts_with(['-', '.', ':'])
            && host.chars().all(|c| c.is_ascii_alphanumeric() || "-.:".contains(c));
        let (Some(owner), Some(repo), Some(kind), Some(number)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        let github = match (host.as_str(), kind) {
            ("github.com" | "www.github.com", "pull") => true,
            ("github.com" | "www.github.com", _) | (_, "pull") => return None,
            (_, "pulls") => false,
            _ => return None,
        };
        let number = number.parse::<u64>().ok().filter(|n| *n > 0)?;
        (host_ok && name(owner) && name(repo)).then(|| {
            let host = if github { "github.com".to_owned() } else { host };
            Self { github, origin: format!("{scheme}://{host}"), repo: format!("{owner}/{repo}"), number }
        })
    }
}

/// Whether `part` names an owner or repository as a command may carry it: no shell, no option.
fn name(part: &str) -> bool {
    !part.is_empty()
        && !part.starts_with(['-', '.'])
        && part.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

/// The stored form of the pull request at `url` if it is on `forge`'s origin and in another form; none if it is on
/// another origin or stored already; an error if it is on the origin but names no pull request the forge can hold.
pub fn canonical_pull(url: &str, forge: &str) -> Result<Option<String>, String> {
    let Some((origin, path)) = split(url) else { return Ok(None) };
    if !origin.eq_ignore_ascii_case(forge) {
        return Ok(None);
    }
    let refused = || {
        format!(
            "{} is no pull request the colony's forge holds: name it {origin}/ACCOUNT/REPO#N (or \
             {origin}/ACCOUNT/REPO/pulls/N), ACCOUNT and REPO each of lowercase letters, digits, - and _",
            url.trim()
        )
    };
    let stored = match ForgePullUrl::parse(url) {
        Some(bus) => bus.to_string(),
        None => {
            let path = path.split(['?', '#']).next().unwrap_or_default();
            let mut parts = path.split('/');
            let (Some(account), Some(repo), Some("pull" | "pulls"), Some(number)) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return Err(refused());
            };
            let number = (!number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit()))
                .then(|| number.parse::<u64>().ok())
                .flatten();
            match number {
                Some(number) if is_name(account) && is_name(repo) => format!("{origin}/{account}/{repo}#{number}"),
                _ => return Err(refused()),
            }
        }
    };
    Ok((stored != url.trim()).then_some(stored))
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

    /// Its key in the forge's state: `pull.ACCOUNT.REPO.N`.
    pub fn key(&self) -> ForgeKey {
        ForgeKey::Pull { account: self.account.clone(), repo: self.repo.clone(), number: self.number }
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

    /// Its key in the forge's state: `run.ACCOUNT.REPO.ID`.
    pub fn key(&self) -> ForgeKey {
        ForgeKey::Run { account: self.account.clone(), repo: self.repo.clone(), run_id: self.run_id.clone() }
    }
}

impl fmt::Display for ForgeRunUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}/runs/{}", self.origin, self.account, self.repo, self.run_id)
    }
}

#[cfg(test)]
mod tests {
    //! The forge's keys, subjects and URLs name the account and the repository as the contract has them, a member is
    //! named by its account, and a value is read only under a key it fits.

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
            author_member: None,
            last_pusher: None,
            task: None,
            thread: None,
            state: ForgePullState::Open,
            parent: None,
            merge_readiness: None,
            review_status: None,
            merge_sha: None,
            blockers: Vec::new(),
            reviews: Vec::new(),
        }
    }

    #[test]
    fn a_review_projection_is_optional_and_isolated_from_the_rest_of_the_pull() {
        let mut value = serde_json::to_value(pull("quang/ants", "https://hub.example/quang/ants#7")).unwrap();
        let head = "abcdef1234567890abcdef1234567890abcdef12";
        value["head"] = head.into();
        assert!(value.get("review_status").is_none());
        let status = serde_json::json!({
            "head": head, "draft": false, "approval_blocked": true, "approved": false,
            "changes_requested": false, "lost_approval": false, "approval_only": false
        });
        value["review_status"] = status.clone();
        let decoded: ForgePull = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&decoded).unwrap()["review_status"], status);
        assert_eq!(decoded.head, head);
        value["review_status"] = serde_json::json!({"head": head, "draft": "false"});
        let decoded: ForgePull = serde_json::from_value(value).unwrap();
        assert!(serde_json::to_value(decoded).unwrap().get("review_status").is_none());
    }

    #[test]
    fn review_status_requires_the_exact_full_head_and_keeps_other_fields_optional() {
        let mut pull = pull("quang/ants", "https://hub.example/quang/ants#7");
        let head = "abcdef1234567890abcdef1234567890abcdef12";
        pull.head = head.to_owned();
        let mut value = serde_json::to_value(&pull).unwrap();
        value["review_status"] = serde_json::json!({"head": head.to_ascii_uppercase(), "approval_only": false});
        let decoded: ForgePull = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(decoded.review_status().unwrap().approval_only, Some(false));
        assert!(decoded.review_status().unwrap().draft.is_none());
        value["review_status"]["head"] = "abcdef".into();
        assert!(serde_json::from_value::<ForgePull>(value.clone()).unwrap().review_status().is_none());
        value["review_status"]["head"] = head.into();
        value["review_status"]["draft"] = "false".into();
        assert!(serde_json::from_value::<ForgePull>(value).unwrap().review_status().is_none());
        pull.head = "abcdef".into();
        pull.review_status = Some(ForgeReviewStatus {
            head: "abcdef".into(),
            draft: None,
            approval_blocked: None,
            approved: None,
            changes_requested: None,
            lost_approval: None,
            approval_only: None,
        });
        assert!(pull.review_status().is_none());
    }

    #[test]
    fn pull_provenance_is_optional_and_account_qualified() {
        let pull = pull("quang/ants", "https://hub.example/quang/ants#7");
        let mut value = serde_json::to_value(&pull).unwrap();
        for key in ["author_member", "last_pusher"] {
            assert!(value.get(key).is_none());
            let mut bare = value.clone();
            bare[key] = "impa".into();
            assert!(serde_json::from_value::<ForgePull>(bare).is_err());
        }
        assert_eq!(serde_json::from_value::<ForgePull>(value.clone()).unwrap(), pull);
        value["author_member"] = "other/impa".into();
        value["last_pusher"] = "third/zelda".into();
        let foreign: ForgePull = serde_json::from_value(value.clone()).unwrap();
        foreign.check("quang", "ants", 7).unwrap();
        assert_eq!(serde_json::to_value(foreign).unwrap(), value);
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
    fn a_rename_must_fit_its_key_and_change_the_handle() {
        let key = ForgeKey::parse("rename.old").unwrap();
        assert!(ForgeKey::parse("rename.Bad").is_err());
        let read = |source, old, new| {
            let value = serde_json::json!({"source":source,"old":old,"new":new});
            key.read(&serde_json::to_vec(&value).unwrap())
        };
        assert!(matches!(read("s1","old","new"), Ok(ForgeValue::Rename(r)) if r.new == "new"));
        assert!(read("", "old", "new").is_err());
        assert!(read("s1", "other", "new").is_err());
        assert!(read("s1", "old", "Bad").is_err());
        assert!(read("s1", "old", "old").is_err());
    }

    #[test]
    fn keys_are_built_and_parsed_back() {
        for (key, text) in [
            (ForgeKey::rename("old").unwrap(), "rename.old"),
            (ForgeKey::meta("S-1").unwrap(), "meta.S-1"),
            (ForgeKey::clock("s_2").unwrap(), "clock.s_2"),
            (ForgeKey::pull("quang", "ants", 7).unwrap(), "pull.quang.ants.7"),
            (ForgeKey::run("quang", "ants", "R-1").unwrap(), "run.quang.ants.R-1"),
        ] {
            assert_eq!(key.to_string(), text);
            assert_eq!(ForgeKey::parse(text).unwrap(), key);
            assert_eq!(text.parse::<ForgeKey>().unwrap(), key);
        }
    }

    #[test]
    fn an_account_or_a_repository_named_as_a_keyword_of_the_key_is_read_by_position() {
        for (text, key) in [
            ("pull.pull.pull.3", ForgeKey::pull("pull", "pull", 3).unwrap()),
            ("pull.quang.pull.3", ForgeKey::pull("quang", "pull", 3).unwrap()),
            ("pull.meta.run.3", ForgeKey::pull("meta", "run", 3).unwrap()),
            ("run.pull.run.R-1", ForgeKey::run("pull", "run", "R-1").unwrap()),
            ("run.quang.meta.R-1", ForgeKey::run("quang", "meta", "R-1").unwrap()),
        ] {
            assert_eq!(key.to_string(), text);
            assert_eq!(ForgeKey::parse(text).unwrap(), key);
        }
        assert_eq!(ForgeKey::parse("meta.pull").unwrap(), ForgeKey::meta("pull").unwrap());
        assert!(ForgeKey::parse("pull.quang.pull").is_err(), "no number");
        assert!(ForgeKey::parse("meta.quang.pull").is_err());
    }

    #[test]
    fn a_key_of_another_form_is_refused() {
        for key in [
            "",
            "meta",
            "meta.",
            "meta.a.b",
            "clock.a b",
            "pull.ants.7",
            "pull.quang.ants",
            "pull.quang.ants.0",
            "pull.quang.ants.07",
            "pull.quang.ants.+7",
            "pull.quang.ants.7.8",
            "pull.Quang.ants.7",
            "pull.quang.Ants.7",
            "pull..ants.7",
            "pull.quang/ants.7",
            "run.ants",
            "run.ants.R-1",
            "run.quang.ants",
            "run.quang.ants.R.1",
            "run.quang.Ants.R-1",
            "other.quang.ants.7",
        ] {
            assert!(ForgeKey::parse(key).is_err(), "{key:?}");
        }
        assert!(ForgeKey::pull("quang", "ants", 0).is_err());
        assert!(ForgeKey::pull("", "ants", 1).is_err());
        assert!(ForgeKey::run("quang", "ants", "").is_err());
    }

    #[test]
    fn a_member_is_named_by_its_account() {
        let member: ForgeMember = "quang/rauru".parse().unwrap();
        assert_eq!((member.account(), member.member().as_str()), ("quang", "rauru"));
        assert_eq!(member.to_string(), "quang/rauru");
        assert_eq!(serde_json::to_string(&member).unwrap(), r#""quang/rauru""#);
        assert_eq!(serde_json::from_str::<ForgeMember>(r#""quang/rauru""#).unwrap(), member);
        assert_eq!(member.local_if("quang"), Some(&"rauru".parse().unwrap()));
        assert_eq!(member.local_if("other"), None, "a member of another account is not the bus's own");
        for bad in ["", "rauru", "/rauru", "quang/", "Quang/rauru", "quang/a/b", "quang/a b", "quang//rauru"] {
            assert!(bad.parse::<ForgeMember>().is_err(), "{bad:?}");
            assert!(serde_json::from_value::<ForgeMember>(serde_json::json!(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_pull_request_url_is_account_qualified() {
        let url = ForgePullUrl::parse("HTTPS://Hub.Example/quang/ants#7").unwrap();
        assert_eq!(
            url,
            ForgePullUrl { origin: BASE.to_owned(), account: "quang".to_owned(), repo: "ants".to_owned(), number: 7 }
        );
        assert_eq!(url.to_string(), "https://hub.example/quang/ants#7");
        assert_eq!(url.key().to_string(), "pull.quang.ants.7");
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
        assert_eq!(url.key().to_string(), "run.quang.ants.R-1");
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
        let key = ForgeKey::pull("quang", "ants", 7).unwrap();
        let value = pull("quang/ants", "https://hub.example/quang/ants#7");
        let read = key.read(&serde_json::to_vec(&value).unwrap()).unwrap();
        let ForgeValue::Pull(read) = read else { panic!("not a pull request") };
        assert_eq!((read.name(), read.account()), ("quang/ants", "quang"));
        for (repo, url) in [
            ("ants", "https://hub.example/quang/ants#7"),
            ("quang/ants", "https://hub.example/ants#7"),
            ("quang/ants", "https://hub.example/quang/tools#7"),
            ("quang/ants", "https://hub.example/other/ants#7"),
            ("quang/ants", "https://hub.example/quang/ants#8"),
            ("quang/tools", "https://hub.example/quang/ants#7"),
            ("other/ants", "https://hub.example/quang/ants#7"),
            ("quang/ants", "https://other.example/quang/ants#7"),
        ] {
            assert!(pull(repo, url).check("quang", "ants", 7).is_err(), "{repo} {url}");
        }
        let ok = pull("quang/ants", "https://hub.example/quang/ants#7");
        assert!(ok.check("quang", "ants", 8).is_err());
        assert!(ok.check("quang", "tools", 7).is_err());
        assert!(ok.check("other", "ants", 7).is_err(), "the same repository name of another account");
        let mut bad = ok.clone();
        bad.source = "a.b".to_owned();
        assert!(bad.check("quang", "ants", 7).is_err());
        bad = ok;
        bad.base_url = "https://hub.example/".to_owned();
        bad.url = "https://hub.example//quang/ants#7".to_owned();
        assert!(bad.check("quang", "ants", 7).is_err(), "a base URL has no trailing slash");
    }

    #[test]
    fn a_check_run_is_read_under_the_key_it_fits() {
        let key = ForgeKey::run("quang", "ants", "R-1").unwrap();
        let value = run("quang/ants", "https://hub.example/quang/ants/runs/R-1");
        let ForgeValue::Run(read) = key.read(&serde_json::to_vec(&value).unwrap()).unwrap() else { panic!() };
        assert_eq!((read.name(), read.account()), ("quang/ants", "quang"));
        for (repo, url) in [
            ("ants", "https://hub.example/quang/ants/runs/R-1"),
            ("quang/ants", "https://hub.example/ants/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/tools/runs/R-1"),
            ("quang/ants", "https://hub.example/other/ants/runs/R-1"),
            ("quang/ants", "https://hub.example/quang/ants/runs/R-2"),
        ] {
            assert!(run(repo, url).check("quang", "ants", "R-1").is_err(), "{repo} {url}");
        }
        assert!(value.check("other", "ants", "R-1").is_err(), "the same repository name of another account");
    }

    #[test]
    fn a_value_of_another_kind_than_its_key_is_refused() {
        let meta = serde_json::json!({ "base_url": BASE, "covered": "2026-12-10T09:00:00Z", "account": "quang" });
        let bytes = serde_json::to_vec(&meta).unwrap();
        assert!(matches!(ForgeKey::meta("S-1").unwrap().read(&bytes), Ok(ForgeValue::Meta(_))));
        assert!(matches!(ForgeKey::pull("quang", "ants", 7).unwrap().read(&bytes), Err(ForgeError::Unreadable(_))));
        assert!(matches!(ForgeKey::clock("S-1").unwrap().read(b"anything"), Ok(ForgeValue::Clock)));
        assert!(ForgeValue::Clock.check(&ForgeKey::meta("S-1").unwrap()).is_err());
    }

    #[test]
    fn an_announcement_names_an_origin_and_an_account() {
        let meta = |base_url: &str| ForgeMeta {
            base_url: base_url.to_owned(),
            covered: at(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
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
        for account in ["", "Quang", "qu/ang", "a.b"] {
            assert!(ForgeMeta { account: account.to_owned(), ..meta(BASE) }.check("S-1").is_err(), "{account:?}");
        }
    }

    #[test]
    fn an_announcement_needs_an_account_and_may_say_what_it_covers_of_the_boards() {
        let bare = r#"{"base_url":"https://hub.example","covered":"2026-12-10T09:00:00Z"}"#;
        assert!(serde_json::from_str::<ForgeMeta>(bare).is_err(), "the account is required");
        let key = ForgeKey::meta("S-1").unwrap();
        let without = br#"{"base_url":"https://hub.example","covered":"2026-12-10T09:00:00Z","account":"quang"}"#;
        let Ok(ForgeValue::Meta(meta)) = key.read(without) else { panic!("unreadable") };
        assert_eq!((meta.account.as_str(), meta.boards_covered), ("quang", None));
        let with = br#"{"base_url":"https://hub.example","covered":"2026-12-10T09:00:00Z","account":"quang",
            "boards_covered":"2026-12-10T08:00:00Z"}"#;
        let Ok(ForgeValue::Meta(meta)) = key.read(with) else { panic!("unreadable") };
        assert_eq!(meta.boards_covered, Some("2026-12-10T08:00:00Z".parse().unwrap()));
        let unsaid = ForgeMeta { boards_covered: None, ..meta };
        assert!(!serde_json::to_string(&unsaid).unwrap().contains("boards_covered"));
    }

    #[test]
    fn an_unknown_field_is_ignored_and_an_unknown_verdict_is_other() {
        let json =
            r#"{"reviewer":"quang/rauru","verdict":"comment","sha":"abc","at":"2026-12-10T09:00:00Z","extra":1}"#;
        let review: ForgeReview = serde_json::from_str(json).unwrap();
        assert_eq!(review.verdict, ForgeReviewVerdict::Other);
        assert!(!review.truncated);
        let bare = r#"{"reviewer":"rauru","verdict":"approve","sha":"abc"}"#;
        assert!(serde_json::from_str::<ForgeReview>(bare).is_err(), "a reviewer has no bare form");
    }
}
