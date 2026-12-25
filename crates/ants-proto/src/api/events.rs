//! SSE event envelopes and scoped entity kinds.

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A stream scope. The wire spelling is preserved and parsed; at most 32 go on a stream.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, JsonSchema)]
#[schemars(transparent)]
pub struct Scope(String);

impl<'de> Deserialize<'de> for Scope {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(|_| serde::de::Error::custom("invalid scope"))
    }
}

impl Scope {
    pub fn new(value: impl Into<String>) -> Result<Self, super::ErrorCode> {
        let value = value.into();
        if value.is_empty() || value.len() > 256 {
            return Err(super::ErrorCode::InvalidRequest);
        }
        let valid = match value.split_once(':') {
            Some((kind, id)) => {
                !id.is_empty()
                    && id.len() <= 128
                    && id.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
                    && matches!(
                        kind,
                        "thread"
                            | "channel"
                            | "inbox"
                            | "read-marks"
                            | "thread-states"
                            | "board"
                            | "task"
                            | "queue"
                            | "milestone"
                            | "trail-run"
                            | "admin"
                            | "home"
                    )
            }
            None => matches!(
                value.as_str(),
                "messages"
                    | "boards"
                    | "milestones"
                    | "trail-runs"
                    | "colony"
                    | "humans"
                    | "identities"
                    | "teams"
                    | "channels"
                    | "revocations"
                    | "status"
                    | "presence"
                    | "reactions"
                    | "accounts-directory"
            ),
        };
        if valid { Ok(Self(value)) } else { Err(super::ErrorCode::InvalidRequest) }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn home_human(&self) -> Option<&str> {
        self.0.strip_prefix("home:")
    }
    pub fn ephemeral(&self) -> bool {
        matches!(self.0.as_str(), "status" | "presence" | "reactions")
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl std::str::FromStr for Scope {
    type Err = super::ErrorCode;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// The kinds carried by events, discriminating snapshot and change bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Message,
    ReadMarker,
    ChannelReadMarkers,
    Reaction,
    ThreadState,
    Home,
    Task,
    Board,
    Queue,
    Milestone,
    Trail,
    TrailRun,
    TrailProgress,
    TrailTip,
    Ant,
    Human,
    Identity,
    Team,
    Channel,
    Machine,
    Settings,
    AdminOrder,
    Moves,
    Revocation,
    Forge,
    Device,
    AccountHandle,
    AccountColony,
    AccountMembership,
    ServiceCreds,
    Lifecycle,
}

/// One entity in a snapshot or change; `body` is the owning wire type's own JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Entity {
    pub kind: EntityKind,
    pub key: String,
    pub rev: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

/// A consistent scoped snapshot. Only the final part carries an SSE `id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Snapshot {
    pub scope: Scope,
    pub part: u32,
    pub last: bool,
    pub watermark: u64,
    pub entities: Vec<Entity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<String>,
}

/// Change operation. Deletes do not carry a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChangeOp {
    Put,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Change {
    pub scope: Scope,
    pub kind: EntityKind,
    pub key: String,
    pub rev: u64,
    pub op: ChangeOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

/// Why one scope must discard its entities and revision memory and take a fresh snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResyncReason {
    StaleCursor,
    Epoch,
    Source,
    Gap,
    SlowConsumer,
    ScopeRevoked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResyncRequired {
    pub scope: Scope,
    pub reason: ResyncReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Revoked {
    pub reason: String,
}

/// Named events, also present in OpenAPI (which cannot express an SSE response itself).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub enum Event {
    Snapshot(Snapshot),
    Change(Change),
    ResyncRequired(ResyncRequired),
    Revoked(Revoked),
    Status(Box<crate::StatusEvent>),
    Presence(crate::Presence),
}

impl Event {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Snapshot(_) => "snapshot",
            Self::Change(_) => "change",
            Self::ResyncRequired(_) => "resync_required",
            Self::Revoked(_) => "revoked",
            Self::Status(_) => "status",
            Self::Presence(_) => "presence",
        }
    }

    /// Whether a non-ephemeral event carries `id`; only the final snapshot part and changes do.
    pub fn carries_id(&self) -> bool {
        match self {
            Self::Change(change) => !change.scope.ephemeral(),
            Self::Snapshot(snapshot) => snapshot.last && !snapshot.scope.ephemeral(),
            _ => false,
        }
    }

    /// One SSE frame. The service supplies a cursor only to events that carry an id.
    pub fn frame(&self, cursor: Option<&str>) -> Result<String, serde_json::Error> {
        use serde::ser::Error;
        if self.carries_id() && cursor.is_none_or(str::is_empty) {
            return Err(serde_json::Error::custom("snapshot last part and change require a cursor"));
        }
        if let Self::Change(change) = self
            && change.op == ChangeOp::Delete
            && change.body.is_some()
        {
            return Err(serde_json::Error::custom("delete carries no body"));
        }
        let data = match self {
            Self::Snapshot(data) => serde_json::to_string(data)?,
            Self::Change(data) => serde_json::to_string(data)?,
            Self::ResyncRequired(data) => serde_json::to_string(data)?,
            Self::Revoked(data) => serde_json::to_string(data)?,
            Self::Status(data) => serde_json::to_string(data)?,
            Self::Presence(data) => serde_json::to_string(data)?,
        };
        let id = cursor.filter(|_| self.carries_id()).map_or_else(String::new, |cursor| format!("id: {cursor}\n"));
        Ok(format!("event: {}\ndata: {data}\n{id}\n", self.name()))
    }
}
