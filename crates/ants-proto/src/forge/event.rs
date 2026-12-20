//! What a bus forge publishes on the stream [`FORGE_STREAM`](crate::FORGE_STREAM) for ants to read: the edge events of
//! a pull request or of a repository's main branch, from which the keeper of `ants signer` links a task's pull request
//! and tells the task's thread.
//!
//! - The subject ([`ForgeSubject`]): `ants.forge.ACCOUNT.REPO.main` or `ants.forge.ACCOUNT.REPO.pull.N`.
//! - The payload ([`ForgeEvent`]), a JSON object: the envelope, then what changed ([`ForgeChange`]), tagged by `kind`,
//!   and for a `checks` change the check runs ([`ForgeCheck`]). A reader ignores a field it does not know and a kind
//!   it does not know.
//! - What makes an event fit its subject and its `Nats-Msg-Id` header ([`ForgeEvent::check`], [`ForgeEvent::read`]):
//!   an event that does not is dropped by a reader, and a publisher checks what it sends.
//!
//! Every free-form text of an event (`body`, `reason`, `summary`, `log_tail`, `name`, `runner`, `branch`) is untrusted
//! data to a reader.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::{ForgeError, ForgeMember, ForgeReviewVerdict, is_name, is_source, origin_ok};
use crate::{MergedPull, TaskId, ThreadId, is_commit_sha};

/// The subject of an event: `ants.forge.ACCOUNT.REPO.main` for one of the main branch, `ants.forge.ACCOUNT.REPO.pull.N`
/// for one of the pull request `N`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ForgeSubject {
    pub account: String,
    pub repo: String,
    /// The pull request the event is of; none for an event of the main branch.
    pub pull: Option<u64>,
}

impl ForgeSubject {
    /// The subscription subject for live events of all repositories in one account.
    pub fn account_events(account: &str) -> Result<String, ForgeError> {
        if !is_name(account) {
            return Err(ForgeError::Segment { what: "account", value: account.to_owned() });
        }
        Ok(format!("{PREFIX}{account}.>"))
    }

    /// The subject of an event of the main branch of the repository `account`/`repo`.
    pub fn main(account: &str, repo: &str) -> Result<Self, ForgeError> {
        Self::new(account, repo, None)
    }

    /// The subject of an event of the pull request `number` of the repository `account`/`repo`.
    pub fn pull(account: &str, repo: &str, number: u64) -> Result<Self, ForgeError> {
        Self::new(account, repo, Some(number))
    }

    fn new(account: &str, repo: &str, pull: Option<u64>) -> Result<Self, ForgeError> {
        if !is_name(account) {
            return Err(ForgeError::Segment { what: "account", value: account.to_owned() });
        }
        if !is_name(repo) {
            return Err(ForgeError::Segment { what: "repository name", value: repo.to_owned() });
        }
        if pull == Some(0) {
            return Err(ForgeError::Segment { what: "pull request number", value: "0".to_owned() });
        }
        Ok(Self { account: account.to_owned(), repo: repo.to_owned(), pull })
    }

    /// The subject `subject` names.
    pub fn parse(subject: &str) -> Result<Self, ForgeError> {
        let bad = || ForgeError::Subject(subject.to_owned());
        let rest = subject.strip_prefix(PREFIX).ok_or_else(bad)?;
        let parts: Vec<&str> = rest.split('.').collect();
        let parsed = match parts[..] {
            [account, repo, "main"] => Self::main(account, repo),
            [account, repo, "pull", number] => {
                let canonical = !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit());
                Self::pull(account, repo, number.parse().ok().filter(|_| canonical).ok_or_else(bad)?)
            }
            _ => return Err(bad()),
        };
        parsed.map_err(|_| bad())
    }
}

/// What a subject of [`FORGE_EVENTS`](crate::FORGE_EVENTS) begins with.
const PREFIX: &str = "ants.forge.";

impl fmt::Display for ForgeSubject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.pull {
            Some(number) => write!(f, "{PREFIX}{}.{}.pull.{number}", self.account, self.repo),
            None => write!(f, "{PREFIX}{}.{}.main", self.account, self.repo),
        }
    }
}

impl std::str::FromStr for ForgeSubject {
    type Err = ForgeError;
    fn from_str(s: &str) -> Result<Self, ForgeError> {
        Self::parse(s)
    }
}

/// One edge event of a forge, the payload of a message of [`FORGE_EVENTS`](crate::FORGE_EVENTS).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeEvent {
    /// The event's id, also the `Nats-Msg-Id` of its message: no whitespace, no control character.
    pub id: String,
    /// The forge's database that wrote it: a source as [`is_source`] has it.
    pub source: String,
    /// The event's place in its source's order, from 1: a reader that has seen a sequence of a source skips it.
    pub sequence: u64,
    /// The origin of the forge's URLs: no trailing slash, `https` or `http`.
    pub base_url: String,
    /// `BASE_URL/REPO#N` for an event of a pull request, `BASE_URL/REPO` for one of the main branch, `REPO` as below.
    pub url: String,
    /// The repository: `ACCOUNT/REPO`.
    pub repo: String,
    /// The pull request the event is of; none for an event of the main branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull: Option<u64>,
    /// The task whose result the pull request is, if the forge knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// The thread of the ant that owns the pull request, if the forge knows one: of a pull request only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
    /// Who made the change: none for what a server did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<ForgeMember>,
    #[serde(flatten)]
    pub change: ForgeChange,
}

/// What changed, tagged by `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ForgeChange {
    Opened {
        branch: String,
        author: ForgeMember,
    },
    Pushed {
        branch: String,
        author: ForgeMember,
    },
    Closed {
        branch: String,
        author: ForgeMember,
    },
    Reviewed {
        reviewer: ForgeMember,
        verdict: ForgeReviewVerdict,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<String>,
    },
    Commented {
        author: ForgeMember,
        body: String,
    },
    Checks {
        checks: Vec<ForgeCheck>,
    },
    Armed,
    Queued,
    LeftQueue {
        reason: String,
    },
    Landed {
        /// The pull request's head commit when it merged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        /// The commit the merge made on the target branch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merge_sha: Option<String>,
    },
    Conflict,
    Ready,
    /// The owner of the repository marked the pull request urgent in the merge queue (`on`), or took the mark off; the
    /// event's `actor` is the owner.
    Urgent {
        on: bool,
    },
    /// Any other kind, which a reader ignores.
    #[serde(other)]
    Other,
}

/// One check run of a `checks` change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCheck {
    pub name: String,
    /// How the run stands, a [`ForgeRunState`](super::ForgeRunState) word: a reader ignores a state it does not know.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_tail: Option<String>,
    /// The run's id, as the `run_id` of its [`ForgeRun`](super::ForgeRun), if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

impl ForgeCheck {
    /// Whether the run failed.
    pub fn failed(&self) -> bool {
        self.state == "failure"
    }
}

impl ForgeChange {
    /// The branch and the author of a change of a pull request's branch: opened, pushed or closed.
    pub fn pull_author(&self) -> Option<(&str, &ForgeMember)> {
        match self {
            Self::Opened { branch, author } | Self::Pushed { branch, author } | Self::Closed { branch, author } => {
                Some((branch, author))
            }
            _ => None,
        }
    }
}

impl ForgeEvent {
    /// The event read from the `payload` of a message on `subject` with the `Nats-Msg-Id` `id`, if it is of the form
    /// above and [`check`](Self::check) accepts it.
    pub fn read(payload: &[u8], subject: &str, id: Option<&str>) -> Result<Self, ForgeError> {
        let event: Self = serde_json::from_slice(payload).map_err(|e| ForgeError::Unreadable(e.to_string()))?;
        event.check(subject, id)?;
        Ok(event)
    }

    /// The account and the name of the repository: `ACCOUNT` and `REPO` of `ACCOUNT/REPO`.
    pub fn account_repo(&self) -> Result<(&str, &str), ForgeError> {
        let bad = || ForgeError::Event("it has an invalid repository".to_owned());
        let (account, repo) = self.repo.split_once('/').ok_or_else(bad)?;
        (is_name(account) && is_name(repo)).then_some((account, repo)).ok_or_else(bad)
    }

    /// The subject the event is published on.
    pub fn subject(&self) -> Result<ForgeSubject, ForgeError> {
        let (account, repo) = self.account_repo()?;
        match self.pull {
            Some(number) => ForgeSubject::pull(account, repo, number),
            None => ForgeSubject::main(account, repo),
        }
    }

    /// The branch and the author of the event, if the change is one of a pull request's branch.
    pub fn pull_author(&self) -> Option<(&str, &ForgeMember)> {
        self.change.pull_author()
    }

    /// The commits a `landed` event tells, as far as it tells valid ones: none for any other kind.
    pub fn merged(&self) -> Option<MergedPull> {
        let ForgeChange::Landed { head, merge_sha } = &self.change else { return None };
        let valid = |sha: &Option<String>| sha.clone().filter(|sha| is_commit_sha(sha));
        let merged = MergedPull { head: valid(head), merge: valid(merge_sha) };
        merged.is_known().then_some(merged)
    }

    /// Whether an event read from `subject` with the `Nats-Msg-Id` `id` is as the contract has it: an id that is the
    /// message's, a source, a sequence, a repository `ACCOUNT/REPO` and a subject that agree, a URL that is
    /// `BASE_URL/ACCOUNT/REPO` and `#N` for a pull request, an origin of a bus forge, a thread only on a pull
    /// request's event, and on a change of its branch, a branch that is the thread's: `ants/AUTHOR/THREAD`.
    pub fn check(&self, subject: &str, id: Option<&str>) -> Result<(), ForgeError> {
        let misfit = |what: &str| Err(ForgeError::Event(what.to_owned()));
        if self.id.is_empty() || self.id.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return misfit("it has an invalid ID");
        }
        if id != Some(self.id.as_str()) {
            return misfit("its ID does not match Nats-Msg-Id");
        }
        if !is_source(&self.source) {
            return misfit("it has an invalid source");
        }
        if self.sequence == 0 {
            return misfit("it has no sequence");
        }
        if self.subject()?.to_string() != subject {
            return misfit("it has the wrong subject");
        }
        let link = self.pull.map_or_else(String::new, |n| format!("#{n}"));
        if !origin_ok(&self.base_url) || self.url != format!("{}/{}{link}", self.base_url, self.repo) {
            return misfit("it has an invalid URL");
        }
        if self.thread.is_some() && self.pull.is_none() {
            return misfit("a main event names a task thread");
        }
        if let Some(thread) = &self.thread
            && let Some((branch, author)) = self.pull_author()
            && branch != crate::worker_branch(author.member(), thread)
        {
            return misfit("the thread does not match the pull branch");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
