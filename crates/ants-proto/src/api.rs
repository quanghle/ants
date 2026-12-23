//! The HTTP and SSE contract of ants-server; no transport or I/O.
//!
//! The checked-in OpenAPI document is generated from [`openapi`]. Existing wire types remain in their owning
//! modules; routes name them and their schemas are included in the document. The cursor codec is server-only.

mod cursor;
mod errors;
mod events;
mod home;
mod registration;
mod routes;
mod schema;

pub use cursor::{Cursor, CursorCodec, CursorError, CursorPrincipal, CursorSource, HostCursor, Position};
pub use errors::{ErrorCode, Problem, Refusal};
pub use events::{Change, ChangeOp, Entity, EntityKind, Event, ResyncReason, ResyncRequired, Revoked, Scope, Snapshot};
pub use home::{AssistantBasis, Home, HomeEvidence, HomeItem, HomeReason, KeyStatus, Lookup};
pub use registration::{
    AdminGrant, NativeRegistration, NonAdminGrant, RegistrationCall, RegistrationChallenge, RegistrationCreated,
    RegistrationDecision, RegistrationDecisionKind, RegistrationDecisionReply, RegistrationGithub, RegistrationPage,
    RegistrationPending, RegistrationPendingState, RegistrationPoll, RegistrationPrivilege, RegistrationRequest,
    RegistrationResponse, RegistrationState, WebCredentials, WebRedemption, WebRegistration,
    registration_signing_bytes,
};
pub use routes::{Auth, Capability, Policy, ROUTES, Role, Route, RowRule, find as route};
pub use schema::openapi;

/// First protocol of the HTTP API. The wire contract changes raise it by at most one.
pub const PROTOCOL: u32 = 1;
/// The earliest protocol supported by this release.
pub const MIN_PROTOCOL: u32 = 1;
/// The signed request domain, independent of Anthub and other services.
pub const SIGNING_DOMAIN: &str = "ants-api-req-v1";
/// Maximum active scopes in a colony stream.
pub const MAX_SCOPES: usize = 32;
/// Maximum open streams per device and colony.
pub const MAX_STREAMS: usize = 16;
/// Initial replay window, independent of stored-message retention.
pub const REPLAY_WINDOW: std::time::Duration = std::time::Duration::from_hours(24);

/// Unsigned discovery; never refuses an older or newer client.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Version {
    pub release: String,
    pub protocol: u32,
    pub min_protocol: u32,
    pub server: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colony: Option<String>,
}

/// The principal and capabilities returned without issuing a session.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Session {
    pub principal: CursorPrincipal,
    pub roles: Vec<Role>,
    pub capabilities: Vec<Capability>,
    pub server_time: chrono::DateTime<chrono::Utc>,
}

/// An opaque continuation token for a list or a bounded message snapshot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Page<T> {
    pub items: Vec<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// A stored message, preserving the wire type of channels and thread notes.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum Message {
    Envelope(Box<crate::Envelope>),
    Channel(Box<crate::ChannelPost>),
    Notes(crate::NotesPost),
    ApprovalRequest(crate::ApprovalRequest),
    ApprovalDecision(crate::ApprovalDecision),
    Dead(Box<crate::DeadLetter>),
    Timeline(crate::Timeline),
    Admin(crate::AdminOrder),
}

/// A stored message and its stream sequence on any message history path, for selective read marking.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct SequencedMessage {
    #[serde(flatten)]
    pub message: Message,
    pub seq: u64,
}

/// The writable message types; read-only message classes are never accepted by POST.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum WritableMessage {
    Envelope(Box<crate::Envelope>),
    Channel(Box<crate::ChannelPost>),
    Notes(crate::NotesPost),
}

/// Inspect an ant's queue, cancel its running prompt, or withdraw a waiting message.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum QueueOperation {
    Cancel(crate::CancelRequest),
    Queue(crate::QueueRequest),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum QueueOperationReply {
    Queue(crate::QueueReply),
    Cancel(crate::CancelReply),
}

/// The wire spelling of an operation's own refusal.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Decision {
    pub id: String,
    pub decision: serde_json::Value,
}

/// The public JWT stored for a human's device.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct DeviceEntry {
    pub jwt: String,
}

/// Resolve the message subject supplied on an attachment upload or download to its owning wire handle.
pub fn attachment_handle(message: &str, id: uuid::Uuid) -> Option<crate::AttachmentHandle> {
    let handle = crate::AttachmentHandle::of_message(message, id)?;
    (handle.message_subject() == message).then_some(handle)
}

/// An observed service health result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Health {
    pub stores: serde_json::Value,
    pub outbox: serde_json::Value,
    pub ingester: serde_json::Value,
    pub daemons: Vec<serde_json::Value>,
    pub revocations: Vec<serde_json::Value>,
}

/// The mutable state of one human thread: reminders, snoozes, marks and done.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminders: Option<crate::Reminders>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozes: Option<crate::ThreadSnoozes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marks: Option<crate::ThreadMarks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done: Option<crate::ThreadDone>,
}

/// Ordered lifecycle records delivered by the hosted directory.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct Lifecycle(pub crate::accounts::SignedRecord<LifecycleEvent>);

/// The original signed lifecycle event in the hosted directory.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum LifecycleEvent {
    Colony(crate::accounts::ColonyEvent),
    Person(crate::accounts::PersonEvent),
    Service(crate::accounts::ServiceEvent),
}

/// Forge state is the owning value for its key, without an extra tag.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum ForgeState {
    Rename(crate::forge::ForgeRename),
    Meta(crate::forge::ForgeMeta),
    Clock(()),
    Pull(Box<crate::forge::ForgePull>),
    Run(Box<crate::forge::ForgeRun>),
    CiRecurrence(Box<crate::forge::ForgeCiRecurrence>),
}

/// Request signing vectors and clients use the exact canonical path and query sent on the wire.
pub fn signing_bytes(method: &str, path_and_query: &str, body: &[u8], timestamp: &str, nonce: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let hash = data_encoding::HEXLOWER.encode(&Sha256::digest(body));
    format!("{SIGNING_DOMAIN}\n{method}\n{path_and_query}\n{hash}\n{timestamp}\n{nonce}").into_bytes()
}

/// Encode one canonical query component (uppercase escapes and no padding).
pub fn encode_query(value: &str) -> String {
    const HEX: &[u8] = b"0123456789ABCDEF";
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 15)]));
        }
    }
    out
}

/// A scope list is bounded and an ephemeral scope never supplies a cursor position.
pub fn scopes(values: &[&str]) -> Result<Vec<Scope>, ErrorCode> {
    if values.len() > MAX_SCOPES {
        return Err(ErrorCode::InvalidRequest);
    }
    if values.contains(&"accounts-directory") {
        return Err(ErrorCode::InvalidRequest);
    }
    values.iter().map(|value| Scope::new(*value)).collect()
}

/// Whether an entire path and query has the canonical escaping and starts at `/v1/`.
pub fn canonical_path(path: &str) -> bool {
    let Some((path, query)) = path.split_once('?') else {
        return canonical_route_path(path);
    };
    if !canonical_route_path(path) {
        return false;
    }
    query.split('&').all(|part| {
        let Some((key, value)) = part.split_once('=') else { return false };
        !key.is_empty()
            && decode_query(key).is_some_and(|decoded| encode_query(&decoded) == key)
            && decode_query(value).is_some_and(|decoded| encode_query(&decoded) == value)
    })
}

fn canonical_route_path(path: &str) -> bool {
    path.starts_with("/v1/")
        && path.split('/').skip(1).all(|part| decode_query(part).is_some_and(|decoded| encode_query(&decoded) == part))
}

fn decode_query(value: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut bytes = value.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let hi = u8::try_from(char::from(bytes.next()?).to_digit(16)?).ok()?;
            let lo = u8::try_from(char::from(bytes.next()?).to_digit(16)?).ok()?;
            out.push(hi * 16 + lo);
        } else if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b);
        } else {
            return None;
        }
    }
    String::from_utf8(out).ok()
}
