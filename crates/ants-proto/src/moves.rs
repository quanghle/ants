//! Moving an ant from one machine to another of the same bus ([`crate::AdminOp::Move`]), both machines' daemons
//! carrying out the same admin order.
//!
//! - Each machine keeps where its moves stand ([`MoveRecord`]) in [`crate::MACHINES_BUCKET`] under [`moves_key`], which
//!   only its host credentials write, and takes them up from there after a restart.
//! - The target asks the source on [`subject::move_asks`] ([`MoveRequest`], signed with the target's host credentials)
//!   what the ant is, to release it, and for its package, chunk by chunk; the source answers on
//!   [`subject::move_replies`] ([`MoveReply`], signed with its own), each answer sealed to the key the request names.
//!   Both are core NATS, stored nowhere.
//! - The ant's identity record decides who serves it: the source marks it moving ([`crate::MovedMark::moving`]), and one
//!   compare-and-set on that mark either hands it to the target ([`crate::Arrived`]) or takes it back.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{
    AdminOp, AdminOrder, DeviceKey, JwtError, Machine, UserId, VerifiedUser, host_user, subject, verify_user_jwt,
};

/// The bytes of a package one answer carries ([`MoveAsk::Chunk`]): sealed and encoded, well under a server's default
/// `max_payload` of 1 MiB.
pub const MOVE_CHUNK: u64 = 256 * 1024;

/// How far from the time it is heard a request or an answer may say it was sent.
pub const MOVE_CLOCK_SKEW: TimeDelta = TimeDelta::minutes(5);

/// Key in [`crate::MACHINES_BUCKET`] of the moves of `machine` ([`Moves`]): `<machine>.moves`, two tokens, apart from
/// the machine's record and its orders' outcomes.
pub fn moves_key(machine: &Machine) -> String {
    format!("{machine}.moves")
}

/// The moves a machine takes part in, in progress or ended lately, under [`moves_key`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Moves {
    pub moves: Vec<MoveRecord>,
}

/// Where a move stands on one of its two machines. Readers should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MoveRecord {
    /// The order, as its admin signed it: the source is its machine, the target the one its op names.
    pub order: AdminOrder,
    /// The machine whose record this is.
    pub machine: Machine,
    pub step: MoveStep,
    /// Why the move failed, or what the step is tried again for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The ant's package, once the source made it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package: Option<MovePackage>,
    /// On the source, the ant's old home, kept for a while after the move.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_home: Option<PathBuf>,
    pub started_at: DateTime<Utc>,
    /// When the move last got further here: a step tried again for its `error` leaves it, so a stuck move shows.
    pub updated_at: DateTime<Utc>,
}

impl MoveRecord {
    /// The record of `order` starting on `machine`.
    pub fn new(order: AdminOrder, machine: Machine) -> Self {
        let now = Utc::now();
        Self {
            order,
            machine,
            step: MoveStep::Checking,
            error: None,
            package: None,
            left_home: None,
            started_at: now,
            updated_at: now,
        }
    }

    pub fn source(&self) -> &Machine {
        &self.order.machine
    }

    /// The machine the ant moves to; none for an order that moves nothing.
    pub fn target(&self) -> Option<&Machine> {
        match &self.order.op {
            AdminOp::Move { to, .. } => Some(to),
            _ => None,
        }
    }

    /// Whether the record's machine is the one the ant leaves.
    pub fn is_source(&self) -> bool {
        self.machine == self.order.machine
    }
}

/// How far a move is on one machine, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MoveStep {
    /// The target checks that it can take the ant, which the source still serves.
    Checking,
    /// The source stops the ant once it is idle and packs it; the target waits for the package.
    Releasing,
    /// The target fetches the package, which the source keeps.
    Fetching,
    /// The target restores the ant and has its key signed.
    Adopting,
    /// The target adopted the ant: the move only goes forward. The target starts the ant, the source removes it.
    Finishing,
    Done,
    /// It ended before the target adopted the ant, which the source serves as before.
    Failed,
}

impl MoveStep {
    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Checking => "checking",
            Self::Releasing => "releasing",
            Self::Fetching => "fetching",
            Self::Adopting => "adopting",
            Self::Finishing => "finishing",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    pub fn ended(self) -> bool {
        matches!(self, Self::Done | Self::Failed)
    }
}

/// A move as its two machines record it, without their private package or paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Move {
    pub order: Uuid,
    pub ant: UserId,
    pub admin: UserId,
    pub from: Machine,
    pub to: Machine,
    pub check: bool,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Stands>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<Stands>,
}

/// Where a move stands on one machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Stands {
    pub step: MoveStep,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl Move {
    /// Whether either machine still has something to do for it.
    pub fn in_progress(&self) -> bool {
        self.source.iter().chain(&self.target).any(|stands| !stands.step.ended())
    }

    /// Its two machines, the one the ant leaves first, with where it stands on each.
    pub fn sides(&self) -> [(&Machine, Option<&Stands>); 2] {
        [(&self.from, self.source.as_ref()), (&self.to, self.target.as_ref())]
    }

    /// What holds it up, as its machines tell.
    pub fn errors(&self) -> Vec<String> {
        self.sides()
            .into_iter()
            .filter_map(|(machine, stands)| Some(format!("{machine}: {}", stands?.error.as_ref()?)))
            .collect()
    }
}

/// The moves the records are of, oldest first, with at most one side per machine.
pub fn merge_moves(records: Vec<MoveRecord>) -> Vec<Move> {
    let mut moves: BTreeMap<Uuid, Move> = BTreeMap::new();
    for record in records {
        let AdminOp::Move { to, check, .. } = &record.order.op else { continue };
        let one = moves.entry(record.order.id).or_insert_with(|| Move {
            order: record.order.id,
            ant: record.order.ant.clone(),
            admin: record.order.admin.clone(),
            from: record.order.machine.clone(),
            to: to.clone(),
            check: *check,
            started_at: record.started_at,
            updated_at: record.updated_at,
            source: None,
            target: None,
        });
        one.started_at = one.started_at.min(record.started_at);
        one.updated_at = one.updated_at.max(record.updated_at);
        let stands = Stands { step: record.step, error: record.error, updated_at: record.updated_at };
        if record.machine == one.from {
            one.source = Some(stands);
        } else if record.machine == one.to {
            one.target = Some(stands);
        }
    }
    moves.into_values().collect()
}

/// A moving ant's package: its home without its work, as one file on the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MovePackage {
    pub size: u64,
    /// SHA-256 of the whole, in lowercase hex.
    pub sha256: String,
}

/// What the target asks the source of a move, on [`subject::move_asks`], signed with its host credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MoveRequest {
    /// The request, which its answer names; a repeat carries the same id.
    pub id: Uuid,
    /// The move order.
    pub order: Uuid,
    /// The machine asking: the order's target.
    pub machine: Machine,
    pub ask: MoveAsk,
    /// The target's encryption key for this move, which answers are sealed to.
    pub xkey: DeviceKey,
    pub sent_at: DateTime<Utc>,
    /// The user JWT of the machine's host credentials.
    pub credentials: String,
    /// Signature of [`MoveRequest::signed`] by their key, base64url without padding.
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MoveAsk {
    /// What the ant is, for the target to check that it can take it: answered with [`MoveAnswer::Offer`].
    Offer,
    /// Stop the ant once idle and pack it: answered with [`MoveAnswer::Releasing`] until it is packed, then with
    /// [`MoveAnswer::Released`]. Asked again, it carries on.
    Release,
    /// The bytes of the package from `offset`, at most [`MOVE_CHUNK`]: answered with [`MoveAnswer::Chunk`].
    Chunk { offset: u64 },
    /// The target ended the move without adopting the ant: it was only a check, or failed for `reason`. Answered with
    /// [`MoveAnswer::Ended`].
    End {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// The source's answer to a [`MoveRequest`], on [`subject::move_replies`], signed with its host credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MoveReply {
    /// The request answered.
    pub id: Uuid,
    pub order: Uuid,
    /// The machine answering: the order's source.
    pub machine: Machine,
    /// The one-off encryption key the answer is sealed from.
    pub xkey: DeviceKey,
    /// The [`MoveAnswer`] as JSON, sealed to the request's `xkey` (nkeys `XKey::seal`), in standard padded base64.
    pub answer: String,
    /// The bytes of a [`MoveAnswer::Chunk`], sealed and encoded the same way; empty for other answers.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,
    pub sent_at: DateTime<Utc>,
    pub credentials: String,
    /// Signature of [`MoveReply::signed`], base64url without padding.
    pub signature: String,
}

/// What a [`MoveReply`] says.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MoveAnswer {
    Offer(Box<MoveOffer>),
    /// The source waits for the ant to go idle, or packs it.
    Releasing,
    Released {
        package: MovePackage,
    },
    /// The bytes asked for are the reply's `data`.
    Chunk {
        offset: u64,
    },
    Ended,
    /// The source refuses, or failed: the move ends, the ant staying where it was.
    Refused {
        reason: String,
    },
}

/// A moving ant as its source machine knows it, for the target to check that it can take it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MoveOffer {
    /// Its settings as a plain `[[ant]]` table holds them, a template's written out, with its shared settings over
    /// them: without its name, credentials and home, and with `workdir` absolute.
    pub settings: Map<String, Value>,
    /// Its home on the source.
    pub home: PathBuf,
    /// The URL of `origin` of the checkout its workdir is in, if it is in one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// The absolute paths outside its home that its settings name: those its `env`, its harness's arguments and its MCP
    /// config hold.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<NamedPath>,
    /// The bytes of its home that travel, about.
    pub size: u64,
    /// What keeps it busy now, if anything: the move waits for it to end, then refuses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub busy: Option<String>,
    /// The work that stays behind.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left: Vec<LeftWork>,
}

/// A path the settings of a moving ant name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NamedPath {
    pub path: PathBuf,
    /// What names it: `env.SSH_KEY`, `harness args`, `.mcp.json`.
    pub named_by: String,
}

/// A worktree a moved ant leaves on its source with work no remote holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LeftWork {
    /// The worktree's path, or after the move the one it has in the old home.
    pub path: PathBuf,
    pub branch: String,
    /// Whether it has uncommitted changes or untracked files.
    pub uncommitted: bool,
    /// Its commits that no remote holds.
    pub unpushed: u64,
}

/// What the outcome of a move order carries as its `result`, from the target the whole and from the source what it left:
/// what `--check` found, and what the move did.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MoveReport {
    /// Where the ant works on the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<PathBuf>,
    /// Its home: on the target the new one, on the source the old one, kept for a while.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<PathBuf>,
    /// The paths its settings name that are missing on the target.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<NamedPath>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left: Vec<LeftWork>,
    /// What keeps it busy, found by a check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub busy: Option<String>,
    /// The bytes of its package; about, for a check.
    pub size: u64,
    /// The public key of its new credentials, on the source that of those revoked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// What did not go as it should and how to mend it: an uplink left as it was, a revocation not pushed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl MoveRequest {
    /// The request of `ask` by `machine`, sent now, to be completed with the credentials' JWT and signature.
    pub fn new(order: Uuid, machine: Machine, ask: MoveAsk, xkey: DeviceKey) -> Self {
        Self {
            id: Uuid::now_v7(),
            order,
            machine,
            ask,
            xkey,
            sent_at: Utc::now(),
            credentials: String::new(),
            signature: String::new(),
        }
    }

    /// The subject it travels on to `source`.
    pub fn subject(&self, source: &Machine) -> String {
        subject::move_asks(source, &self.order)
    }

    /// What the host key signs: every field but the JWT and the signature, one per line.
    pub fn signed(&self) -> Vec<u8> {
        let ask = serde_json::to_string(&self.ask).expect("an ask serializes");
        let sent_at = self.sent_at.to_rfc3339_opts(SecondsFormat::Nanos, true);
        let (id, order) = (self.id.to_string(), self.order.to_string());
        ["ants-move-request", &id, &order, self.machine.as_str(), &ask, self.xkey.as_str(), &sent_at]
            .join("\n")
            .into_bytes()
    }

    /// Check that the request, heard at `now`, is signed with the host credentials of its machine, which one of
    /// `accounts` issued. Whether their key is revoked, and the order the machine's, the caller checks.
    pub fn verify<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        now: DateTime<Utc>,
    ) -> Result<VerifiedUser, MoveError> {
        verify_host(&self.credentials, &self.machine, accounts, &self.signed(), &self.signature, self.sent_at, now)
    }
}

impl MoveReply {
    /// The reply of `machine` to `request`, sent now, with the sealed `answer` and `data`, to be completed with the
    /// credentials' JWT and signature.
    pub fn new(request: &MoveRequest, machine: Machine, xkey: DeviceKey, answer: String, data: String) -> Self {
        Self {
            id: request.id,
            order: request.order,
            machine,
            xkey,
            answer,
            data,
            sent_at: Utc::now(),
            credentials: String::new(),
            signature: String::new(),
        }
    }

    pub fn subject(&self) -> String {
        subject::move_replies(&self.machine, &self.order)
    }

    /// What the host key signs: every field but the JWT and the signature, one per line.
    pub fn signed(&self) -> Vec<u8> {
        let sent_at = self.sent_at.to_rfc3339_opts(SecondsFormat::Nanos, true);
        let (id, order) = (self.id.to_string(), self.order.to_string());
        ["ants-move-reply", &id, &order, self.machine.as_str(), self.xkey.as_str(), &self.answer, &self.data, &sent_at]
            .join("\n")
            .into_bytes()
    }

    /// [`MoveRequest::verify`], for a reply.
    pub fn verify<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        now: DateTime<Utc>,
    ) -> Result<VerifiedUser, MoveError> {
        verify_host(&self.credentials, &self.machine, accounts, &self.signed(), &self.signature, self.sent_at, now)
    }
}

/// Why a daemon ignores what it hears of a move.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MoveError {
    #[error("the host credentials: {0}")]
    Credentials(#[from] JwtError),
    #[error("signed by the credentials of {named}, not by the host credentials of {machine}")]
    NotTheHost { named: UserId, machine: Machine },
    #[error("sent at {0}, too far from now")]
    Stale(DateTime<Utc>),
}

fn verify_host<'a>(
    jwt: &str,
    machine: &Machine,
    accounts: impl IntoIterator<Item = &'a str>,
    signed: &[u8],
    signature: &str,
    sent_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<VerifiedUser, MoveError> {
    let host = verify_user_jwt(jwt, accounts, u64::try_from(now.timestamp()).unwrap_or_default())?;
    if host.id.as_str() != host_user(machine) {
        return Err(MoveError::NotTheHost { named: host.id, machine: machine.clone() });
    }
    host.check_signature(signed, signature)?;
    if (sent_at - now).abs() > MOVE_CLOCK_SKEW {
        return Err(MoveError::Stale(sent_at));
    }
    Ok(host)
}

#[cfg(test)]
mod tests {
    use data_encoding::BASE64URL_NOPAD;
    use nkeys::KeyPair;

    use super::*;
    use crate::test_support::user_jwt;

    fn m(s: &str) -> Machine {
        s.parse().unwrap()
    }

    #[test]
    fn a_request_counts_only_from_its_machine_s_host_credentials() {
        let (account, host) = (KeyPair::new_account(), KeyPair::new_user());
        let xkey: DeviceKey = format!("X{}", "A".repeat(55)).parse().unwrap();
        let mut request = MoveRequest::new(Uuid::now_v7(), m("m2"), MoveAsk::Chunk { offset: 7 }, xkey);
        request.credentials = user_jwt(&account, &host, "host-m2", &[], None);
        request.signature = BASE64URL_NOPAD.encode(&host.sign(&request.signed()).unwrap());
        let (accounts, now) = ([account.public_key()], Utc::now());
        let accounts = || accounts.iter().map(String::as_str);
        assert_eq!(request.verify(accounts(), now).unwrap().public_key, host.public_key());
        assert!(matches!(request.verify(accounts(), now + TimeDelta::hours(1)), Err(MoveError::Stale(_))));
        assert!(matches!(request.verify([], now), Err(MoveError::Credentials(JwtError::ForeignAccount(_)))));

        let other = MoveRequest { machine: m("m3"), ..request.clone() };
        assert!(matches!(other.verify(accounts(), now), Err(MoveError::NotTheHost { .. })));
        let changed = MoveRequest { ask: MoveAsk::Release, ..request };
        assert!(matches!(changed.verify(accounts(), now), Err(MoveError::Credentials(JwtError::BadSignature(_)))));
    }
}
