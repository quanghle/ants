//! The routes and authorization policy, shared by Rust clients and the service.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The credentials that may call a route. The service adds no implicit bearer or session rights.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Human,
    Admin,
    Web,
    AssistantOf,
    Ant,
    Webhook,
    Observer,
    Forge,
    Keeper,
    Host,
    DirectoryReader,
    Signer,
    Server,
}

impl Role {
    pub const ALL: [Self; 13] = [
        Self::Human,
        Self::Admin,
        Self::Web,
        Self::AssistantOf,
        Self::Ant,
        Self::Webhook,
        Self::Observer,
        Self::Forge,
        Self::Keeper,
        Self::Host,
        Self::DirectoryReader,
        Self::Signer,
        Self::Server,
    ];
}

/// How a request authenticates. Colony routes never accept a directory reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Auth {
    None,
    Device,
    Directory,
    RegistrationProof,
    WebRedemption,
}

/// The SQL writer rule applied inside the transaction, not a replacement for route policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RowRule {
    SelfOnly,
    Human,
    Host,
    Keeper,
    Server,
}

/// Capabilities are returned by the session route; they never grant a right on their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    TasksRead,
    TrailsRead,
    Taskread,
    HomeRead,
    TeamsWrite,
    MessagingWrite,
    ThreadStatesRead,
    ThreadStatesWrite,
    Admin,
    Forge,
    Revocations,
    DeviceKeysRead,
    DeviceKeysWrite,
    DirectoryRead,
}

/// Authorization for a route; the caller checks principal and row separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub auth: Auth,
    pub roles: &'static [Role],
    pub row: Option<RowRule>,
    pub capability: Option<Capability>,
}

/// One route in the public API. The method and path are static; schemas name wire types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route {
    pub method: &'static str,
    pub path: &'static str,
    pub request: Option<&'static str>,
    pub answer: &'static str,
    pub policy: Policy,
    pub scopes: &'static [&'static str],
    pub errors: &'static [super::ErrorCode],
}

impl Route {
    /// Whether `role` may call the route; `None` means no role is required for an unsigned route.
    pub fn allows(self, role: Option<Role>) -> bool {
        if self.policy.auth != Auth::Device && self.policy.auth != Auth::Directory {
            return true;
        }
        role.is_some_and(|role| self.policy.roles.contains(&role))
    }

    /// The two actual SSE operations; a forge's POST is an ordinary JSON request.
    pub fn events(self) -> bool {
        self.method == "GET" && matches!(self.path, "/v1/colonies/{c}/events" | "/v1/host/directory/events")
    }

    /// A caller's role may request a scope only if it has this right, separately from route access.
    pub fn allows_scope(self, role: impl Into<Option<Role>>, scope: &str) -> bool {
        let role = role.into();
        if !self.events() || !self.allows(role) {
            return false;
        }
        if self.path == "/v1/host/directory/events" {
            return scope == "accounts-directory";
        }
        if scope == "revocations" {
            return matches!(role, Some(Forge | Server));
        }
        if role == Some(Forge) {
            return false;
        }
        if scope.starts_with("read-marks:") && !role.is_some_and(|role| MARK_MUTATE.contains(&role)) {
            return false;
        }
        (scope != "presence" || role != Some(Web))
            && self.scopes.iter().any(|pattern| {
                pattern == &scope
                    || pattern.split_once(':').is_some_and(|(prefix, _)| {
                        scope.split_once(':').is_some_and(|(value, id)| prefix == value && !id.is_empty())
                    })
            })
            && scope != "accounts-directory"
    }

    /// Human scopes are fenced to their own principal, or an assistant's standing designation.
    pub fn allows_scope_for(self, role: Role, scope: &str, principal: &str, assistant_of: Option<&str>) -> bool {
        if !self.allows_scope(role, scope) {
            return false;
        }
        let Some((kind, human)) = scope.split_once(':') else { return true };
        if !matches!(kind, "home" | "thread-states" | "inbox" | "read-marks") {
            return true;
        }
        (human == principal && role != AssistantOf) || (role == AssistantOf && assistant_of == Some(human))
    }

    /// Whether this is an assistant-management route.
    pub fn assistant(self) -> bool {
        self.path.starts_with("/v1/colonies/{c}/humans/{human}/assistant")
            || self.path.starts_with("/v1/colonies/{c}/assistants/{human}")
    }

    /// Substitute path parameters, preserving the route's leading `/v1/`.
    pub fn path(self, params: &[(&str, &str)]) -> String {
        let mut path = self.path.to_owned();
        for (key, value) in params {
            path = path.replace(&format!("{{{key}}}"), &super::encode_query(value));
        }
        path
    }
}

use super::ErrorCode::*;
use Capability::{
    DeviceKeysRead, DeviceKeysWrite, DirectoryRead, HomeRead, Revocations, TasksRead, TeamsWrite, TrailsRead,
};
use Role::*;
use RowRule::{Host as HostRow, Human as HumanRow, Keeper as KeeperRow, SelfOnly, Server as ServerRow};

const READ: &[Role] = &[Human, Admin, Web, AssistantOf, Ant, Keeper, Server];
const EVENTS: &[Role] = &[Human, Admin, Web, AssistantOf, Ant, Forge, Keeper, Server];
const HUMAN: &[Role] = &[Human, Admin, Web, AssistantOf, Ant, Keeper, Server];
const MUTATE: &[Role] = &[Human, Admin, AssistantOf, Ant, Keeper, Server];
const HUMAN_MUTATE: &[Role] = &[Human, Admin, Keeper, Server];
const HUMAN_WRITE: &[Role] = &[Human, Admin];
const DIRECTORY_WRITE: &[Role] = &[Human, Admin, Server];
const MOVE_READ: &[Role] = &[Human, Admin];
const GRANT_READ: &[Role] = &[Human, Admin, Web, AssistantOf, Ant];
const HELD_READ: &[Role] = &[Human, Admin, AssistantOf];
const SPEND: &[Role] = &[Human, Admin, AssistantOf];
const METADATA_WRITE: &[Role] = &[Human, Admin, AssistantOf, Server];
const SUMMARY_READ: &[Role] = &[Human, Admin, Web, AssistantOf, Server];
const NOTIFY_READ: &[Role] = &[Human, Admin, Web, Server];
const NOTIFY_WRITE: &[Role] = &[Human, Admin, Server];
const WEB_MUTATE: &[Role] = &[Human, Admin, Web, AssistantOf, Ant, Keeper, Server];
const SAVED_MUTATE: &[Role] = &[Human, Admin, AssistantOf, Ant, Keeper, Server];
const MAP_MUTATE: &[Role] = &[Human, Admin, Server];
const RATE: &[Role] = &[Ant, AssistantOf, Server];
const TASK_READ: &[Role] = &[Human, Admin, Web, AssistantOf, Ant, Forge, Keeper, Server];
pub(super) const MARK_MUTATE: &[Role] = &[Human, Admin, Web, AssistantOf, Keeper, Server];
const ADMIN: &[Role] = &[Admin, Server];
const INTERNAL: &[Role] = &[Signer, Server];
const ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const TEAM_READ_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    Refused,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const THREAD_TRAIL_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    CapabilityMissing,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const TRAIL_PAGE_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    CapabilityMissing,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const WRITE_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotYours,
    NotFound,
    Conflict,
    IdempotencyConflict,
    Fenced,
    Refused,
    Invalid,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const RETAINED_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    Gone,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const DEAD_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const SEARCH_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const NOTIFY_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotYours,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const UPLOAD_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotYours,
    NotFound,
    Conflict,
    IdempotencyConflict,
    Fenced,
    Refused,
    PayloadTooLarge,
    Invalid,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const EVENT_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    CapabilityMissing,
    NotFound,
    Fenced,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
/// A directory reader signs as a service: it has no device role to fence.
const DIRECTORY_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    CapabilityMissing,
    NotFound,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const REGISTRATION_CREATE_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    NotFound,
    Conflict,
    IdempotencyConflict,
    PayloadTooLarge,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const REGISTRATION_POLL_ERRORS: &[super::ErrorCode] =
    &[InvalidRequest, NotFound, Gone, PayloadTooLarge, VersionMismatch, RateLimited, Unavailable];
const REGISTRATION_DECISION_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    IdempotencyConflict,
    Fenced,
    Gone,
    PayloadTooLarge,
    VersionMismatch,
    RateLimited,
    Unavailable,
];
const REGISTRATION_REDEEM_ERRORS: &[super::ErrorCode] =
    &[InvalidRequest, Forbidden, NotFound, PayloadTooLarge, VersionMismatch, RateLimited, Unavailable];
const REGISTRATION_LIST_ERRORS: &[super::ErrorCode] = &[
    InvalidRequest,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    NotFound,
    Fenced,
    PayloadTooLarge,
    VersionMismatch,
    RateLimited,
    Unavailable,
];

const fn policy(auth: Auth, roles: &'static [Role], row: Option<RowRule>, capability: Option<Capability>) -> Policy {
    Policy { auth, roles, row, capability }
}

const fn registration_errors(method: &str, path: &str) -> Option<&'static [super::ErrorCode]> {
    if same_path(path, "/v1/colonies/{c}/registrations") {
        if method.as_bytes()[0] == b'P' { Some(REGISTRATION_CREATE_ERRORS) } else { Some(REGISTRATION_LIST_ERRORS) }
    } else if same_path(path, "/v1/colonies/{c}/registrations/{id}") {
        Some(REGISTRATION_POLL_ERRORS)
    } else if same_path(path, "/v1/colonies/{c}/registrations/{id}/decision") {
        Some(REGISTRATION_DECISION_ERRORS)
    } else if same_path(path, "/v1/colonies/{c}/registrations/{id}/redeem") {
        Some(REGISTRATION_REDEEM_ERRORS)
    } else {
        None
    }
}

const fn route(
    method: &'static str,
    path: &'static str,
    request: Option<&'static str>,
    answer: &'static str,
    policy: Policy,
    scopes: &'static [&'static str],
) -> Route {
    if let Some(errors) = registration_errors(method, path) {
        return Route { method, path, request, answer, policy, scopes, errors };
    }
    let errors: &[super::ErrorCode] = if matches!(policy.auth, Auth::None) {
        if method.as_bytes()[0] == b'G' && path.len() == 11 {
            &[]
        } else {
            &[InvalidRequest, Invalid, NotFound, RateLimited, Unavailable]
        }
    } else if matches!(method.as_bytes()[0], b'P' | b'D') {
        if same_path(path, "/v1/colonies/{c}/attachments")
            || same_path(path, "/v1/colonies/{c}/messages")
            || same_path(path, "/v1/colonies/{c}/forge/state/{key}")
        {
            UPLOAD_ERRORS
        } else {
            WRITE_ERRORS
        }
    } else if same_path(path, "/v1/host/directory/events") {
        DIRECTORY_ERRORS
    } else if method.as_bytes()[0] == b'G' && events_path(path) {
        EVENT_ERRORS
    } else if method.as_bytes()[0] == b'G' && same_path(path, "/v1/colonies/{c}/dead") {
        DEAD_ERRORS
    } else if method.as_bytes()[0] == b'G'
        && (same_path(path, "/v1/colonies/{c}/teams") || same_path(path, "/v1/colonies/{c}/teams/repair"))
    {
        TEAM_READ_ERRORS
    } else if method.as_bytes()[0] == b'G'
        && (same_path(path, "/v1/colonies/{c}/messages/search")
            || same_path(path, "/v1/colonies/{c}/threads")
            || same_path(path, "/v1/colonies/{c}/ants/{name}/orders")
            || same_path(path, "/v1/colonies/{c}/tasks/{id}/history"))
    {
        SEARCH_ERRORS
    } else if method.as_bytes()[0] == b'G' && same_path(path, "/v1/colonies/{c}/notifications/{human}") {
        NOTIFY_ERRORS
    } else if method.as_bytes()[0] == b'G' && same_path(path, "/v1/colonies/{c}/threads/{t}/trail-runs") {
        THREAD_TRAIL_ERRORS
    } else if method.as_bytes()[0] == b'G'
        && (same_path(path, "/v1/colonies/{c}/trails")
            || same_path(path, "/v1/colonies/{c}/trails/{name}/tips")
            || same_path(path, "/v1/colonies/{c}/trails/{name}/ratings")
            || same_path(path, "/v1/colonies/{c}/trail-runs/{id}/journal")
            || same_path(path, "/v1/colonies/{c}/trail-runs/{id}/children")
            || same_path(path, "/v1/colonies/{c}/boards/{b}/questions")
            || same_path(path, "/v1/colonies/{c}/trail-map")
            || same_path(path, "/v1/colonies/{c}/trail-map/proposals"))
    {
        TRAIL_PAGE_ERRORS
    } else if method.as_bytes()[0] == b'G'
        && (same_path(path, "/v1/colonies/{c}/trail-runs/{id}/pending")
            || same_path(path, "/v1/colonies/{c}/trail-map/places/{place}"))
    {
        THREAD_TRAIL_ERRORS
    } else if method.as_bytes()[0] == b'G'
        && (same_path(path, "/v1/colonies/{c}/messages")
            || same_path(path, "/v1/colonies/{c}/messages/{id}")
            || same_path(path, "/v1/colonies/{c}/threads/{t}/messages")
            || same_path(path, "/v1/colonies/{c}/channels/{name}/messages")
            || same_path(path, "/v1/colonies/{c}/inbox")
            || same_path(path, "/v1/colonies/{c}/attachments/{id}")
            || same_path(path, "/v1/colonies/{c}/tasks/{id}")
            || same_path(path, "/v1/colonies/{c}/boards/{b}/tasks")
            || same_path(path, "/v1/colonies/{c}/queue/{holder}")
            || same_path(path, "/v1/colonies/{c}/trail-runs")
            || same_path(path, "/v1/colonies/{c}/trail-runs/{id}"))
    {
        RETAINED_ERRORS
    } else {
        ERRORS
    };
    Route { method, path, request, answer, policy, scopes, errors }
}

const fn events_path(path: &str) -> bool {
    same_path(path, "/v1/colonies/{c}/events") || same_path(path, "/v1/host/directory/events")
}

const fn same_path(path: &str, expected: &str) -> bool {
    let (path, expected) = (path.as_bytes(), expected.as_bytes());
    if path.len() != expected.len() {
        return false;
    }
    let mut index = 0;
    while index < path.len() {
        if path[index] != expected[index] {
            return false;
        }
        index += 1;
    }
    true
}

const fn d() -> Policy {
    policy(Auth::Device, READ, None, None)
}
const fn h() -> Policy {
    policy(Auth::Device, HUMAN, Some(HumanRow), None)
}
const fn w() -> Policy {
    policy(Auth::Device, HUMAN_MUTATE, Some(HumanRow), None)
}
const fn m() -> Policy {
    policy(Auth::Device, MUTATE, Some(SelfOnly), None)
}
const fn wm() -> Policy {
    policy(Auth::Device, WEB_MUTATE, Some(SelfOnly), None)
}
const fn tasks() -> Policy {
    policy(Auth::Device, TASK_READ, Some(KeeperRow), Some(TasksRead))
}
const fn trails() -> Policy {
    policy(Auth::Device, READ, None, Some(TrailsRead))
}

/// Routes in design order. The generated document and route lookups use this same list.
pub const ROUTES: &[Route] = &[
    route("GET", "/v1/version", None, "Version", policy(Auth::None, &[], None, None), &[]),
    route("GET", "/v1/colonies/{c}/session", None, "Session", d(), &[]),
    route("GET", "/v1/colonies/{c}/health", None, "Health", d(), &[]),
    route(
        "GET",
        "/v1/colonies/{c}/events",
        None,
        "Event",
        policy(Auth::Device, EVENTS, None, None),
        &[
            "messages",
            "thread:<id>",
            "channel:<name>",
            "inbox:<name>",
            "read-marks:<human>",
            "thread-states:<human>",
            "board:<b>",
            "task:<id>",
            "queue:<holder>",
            "boards",
            "milestones",
            "milestone:<id>",
            "trail-runs",
            "trail-run:<id>",
            "colony",
            "humans",
            "identities",
            "teams",
            "channels",
            "admin:<machine>",
            "revocations",
            "home:<human>",
            "status",
            "presence",
            "reactions",
        ],
    ),
    route(
        "GET",
        "/v1/host/directory/events",
        None,
        "Event",
        policy(Auth::Directory, &[DirectoryReader], Some(HostRow), Some(DirectoryRead)),
        &["accounts-directory"],
    ),
    route("POST", "/v1/colonies/{c}/messages", Some("WritableMessage"), "Message", wm(), &["messages"]),
    route("GET", "/v1/colonies/{c}/messages", None, "MessagePage", d(), &["messages"]),
    route("GET", "/v1/colonies/{c}/messages/search", None, "MessagePage", d(), &["messages"]),
    route("GET", "/v1/colonies/{c}/messages/{id}", None, "Message", d(), &["messages"]),
    route("GET", "/v1/colonies/{c}/threads", None, "ThreadPage", d(), &["messages"]),
    route("GET", "/v1/colonies/{c}/threads/{t}", None, "ThreadMetadata", d(), &["thread:<id>"]),
    route("GET", "/v1/colonies/{c}/threads/{t}/title", None, "ThreadTitle", d(), &["thread:<id>"]),
    route(
        "PUT",
        "/v1/colonies/{c}/threads/{t}/title",
        Some("ThreadTitle"),
        "ThreadTitle",
        policy(Auth::Device, METADATA_WRITE, None, None),
        &["thread:<id>"],
    ),
    route(
        "DELETE",
        "/v1/colonies/{c}/threads/{t}/title",
        None,
        "ThreadTitle",
        policy(Auth::Device, METADATA_WRITE, None, None),
        &["thread:<id>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/threads/{t}/summary",
        None,
        "ThreadSummary",
        policy(Auth::Device, SUMMARY_READ, None, None),
        &["thread:<id>"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/threads/{t}/summary",
        Some("ThreadSummary"),
        "ThreadSummary",
        policy(Auth::Device, METADATA_WRITE, None, None),
        &["thread:<id>"],
    ),
    route(
        "DELETE",
        "/v1/colonies/{c}/threads/{t}/summary",
        None,
        "ThreadSummary",
        policy(Auth::Device, METADATA_WRITE, None, None),
        &["thread:<id>"],
    ),
    route("GET", "/v1/colonies/{c}/threads/{t}/messages", None, "MessagePage", d(), &["thread:<id>"]),
    route("GET", "/v1/colonies/{c}/threads/{t}/links", None, "ThreadLinks", d(), &[]),
    route("GET", "/v1/colonies/{c}/threads/{t}/trail-runs", None, "ThreadTrailRuns", trails(), &["trail-runs"]),
    route("GET", "/v1/colonies/{c}/channels/{name}/messages", None, "MessagePage", d(), &["channel:<name>"]),
    route("GET", "/v1/colonies/{c}/channels", None, "ChannelPage", d(), &["channels"]),
    route(
        "POST",
        "/v1/colonies/{c}/channels",
        Some("ChannelWrite"),
        "ChannelEntry",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["channels"],
    ),
    route("GET", "/v1/colonies/{c}/channels/{name}", None, "ChannelEntry", d(), &["channels"]),
    route(
        "PUT",
        "/v1/colonies/{c}/channels/{name}",
        Some("ChannelWrite"),
        "ChannelEntry",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["channels"],
    ),
    route(
        "DELETE",
        "/v1/colonies/{c}/channels/{name}",
        None,
        "ChannelEntry",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["channels"],
    ),
    route("GET", "/v1/colonies/{c}/inbox", None, "MessagePage", d(), &["inbox:<name>"]),
    route(
        "GET",
        "/v1/colonies/{c}/read-marks/{name}",
        None,
        "ReadMarker",
        policy(Auth::Device, MARK_MUTATE, Some(SelfOnly), None),
        &["read-marks:<human>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/channel-marks/{human}",
        None,
        "ChannelReadMarkers",
        policy(Auth::Device, MARK_MUTATE, Some(SelfOnly), None),
        &["read-marks:<human>"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/channel-marks/{human}",
        Some("ChannelReadMarkers"),
        "ChannelReadMarkers",
        policy(Auth::Device, MARK_MUTATE, Some(SelfOnly), None),
        &["read-marks:<human>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/notifications/{human}",
        None,
        "NotifyPrefs",
        policy(Auth::Device, NOTIFY_READ, Some(HumanRow), None),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/notifications/{human}",
        Some("NotifyPrefs"),
        "NotifyPrefs",
        policy(Auth::Device, NOTIFY_WRITE, Some(HumanRow), None),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/read-marks/{name}",
        Some("ReadMarker"),
        "ReadMarker",
        policy(Auth::Device, MARK_MUTATE, Some(SelfOnly), None),
        &["read-marks:<human>"],
    ),
    route("GET", "/v1/colonies/{c}/reactions", None, "MessageReactions", d(), &["reactions"]),
    route("POST", "/v1/colonies/{c}/reactions", Some("ReactionsRequest"), "ReactionsReply", m(), &["reactions"]),
    route("POST", "/v1/colonies/{c}/attachments", Some("AttachmentBytes"), "Attachment", wm(), &["messages"]),
    route("GET", "/v1/colonies/{c}/attachments/{id}", None, "Attachment", d(), &["messages"]),
    route(
        "POST",
        "/v1/colonies/{c}/tool-requests/{id}/decision",
        Some("Decision"),
        "Decision",
        policy(Auth::Device, &[Human, Admin, Web, Server], Some(SelfOnly), None),
        &["messages"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/thread-states/{human}/reminders",
        None,
        "Reminders",
        h(),
        &["thread-states:<human>"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/thread-states/{human}/reminders",
        Some("Reminders"),
        "Reminders",
        w(),
        &["thread-states:<human>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/thread-states/{human}/snoozes",
        None,
        "ThreadSnoozes",
        h(),
        &["thread-states:<human>"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/thread-states/{human}/snoozes",
        Some("ThreadSnoozes"),
        "ThreadSnoozes",
        w(),
        &["thread-states:<human>"],
    ),
    route("GET", "/v1/colonies/{c}/thread-states/{human}/marks", None, "ThreadMarks", h(), &["thread-states:<human>"]),
    route(
        "PUT",
        "/v1/colonies/{c}/thread-states/{human}/marks",
        Some("ThreadMarks"),
        "ThreadMarks",
        w(),
        &["thread-states:<human>"],
    ),
    route("GET", "/v1/colonies/{c}/thread-states/{human}/done", None, "ThreadDone", h(), &["thread-states:<human>"]),
    route(
        "PUT",
        "/v1/colonies/{c}/thread-states/{human}/done",
        Some("ThreadDone"),
        "ThreadDone",
        w(),
        &["thread-states:<human>"],
    ),
    route("DELETE", "/v1/colonies/{c}/thread-states/{human}/done", None, "ThreadDone", w(), &["thread-states:<human>"]),
    route(
        "GET",
        "/v1/colonies/{c}/home/{human}",
        None,
        "Home",
        policy(Auth::Device, &[Human, Admin, Web, Server], Some(HumanRow), Some(HomeRead)),
        &["home:<human>"],
    ),
    route("GET", "/v1/colonies/{c}/dead", None, "DeadLetterPage", d(), &["messages"]),
    route("POST", "/v1/colonies/{c}/dead/{id}/replay", None, "Envelope", w(), &["messages"]),
    route("POST", "/v1/colonies/{c}/dead/{id}/drop", None, "Envelope", w(), &["messages"]),
    route(
        "POST",
        "/v1/colonies/{c}/queue",
        Some("QueueOperation"),
        "QueueOperationReply",
        policy(Auth::Device, &[Human, Admin, AssistantOf, Keeper, Server], Some(SelfOnly), None),
        &["messages"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/channels/{name}/admin",
        Some("ChannelAdminRequest"),
        "ChannelAdminReply",
        m(),
        &["channels"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/tasks/requests",
        Some("TaskRequest"),
        "TaskReply",
        policy(Auth::Device, MUTATE, Some(KeeperRow), Some(TasksRead)),
        &["boards", "board:<b>", "task:<id>", "queue:<holder>"],
    ),
    route("GET", "/v1/colonies/{c}/tasks/{id}", None, "Task", tasks(), &["task:<id>"]),
    route("GET", "/v1/colonies/{c}/tasks/{id}/history", None, "TaskHistoryPage", tasks(), &["task:<id>"]),
    route("GET", "/v1/colonies/{c}/boards", None, "BoardPage", tasks(), &["boards"]),
    route(
        "POST",
        "/v1/colonies/{c}/boards",
        Some("BoardWrite"),
        "Board",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["boards"],
    ),
    route("GET", "/v1/colonies/{c}/boards/{b}", None, "Board", tasks(), &["boards"]),
    route(
        "PUT",
        "/v1/colonies/{c}/boards/{b}",
        Some("BoardWrite"),
        "Board",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["boards"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/boards/{b}/pause",
        None,
        "Board",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["boards"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/boards/{b}/resume",
        None,
        "Board",
        policy(Auth::Device, DIRECTORY_WRITE, None, None),
        &["boards"],
    ),
    route("GET", "/v1/colonies/{c}/boards/{b}/tasks", None, "TaskPage", tasks(), &["board:<b>"]),
    route(
        "GET",
        "/v1/colonies/{c}/boards/{b}/questions",
        None,
        "BoardQuestionPage",
        policy(Auth::Device, &[Human, Admin, Web, AssistantOf, Keeper, Server], Some(KeeperRow), Some(TasksRead)),
        &["board:<b>", "messages"],
    ),
    route("GET", "/v1/colonies/{c}/queue/{holder}", None, "QueuePage", tasks(), &["queue:<holder>"]),
    route("GET", "/v1/colonies/{c}/tasks/{id}/why", None, "TaskReadReply", tasks(), &["task:<id>"]),
    // No scope: the evidence is the keeper's, not a record of the task log, so no event says it changed.
    route("GET", "/v1/colonies/{c}/review-blockers", None, "TaskReadReply", tasks(), &[]),
    route("GET", "/v1/colonies/{c}/milestones", None, "MilestoneListSnapshot", tasks(), &["milestones"]),
    route("GET", "/v1/colonies/{c}/milestones/{id}", None, "MilestoneSnapshot", tasks(), &["milestone:<id>"]),
    route(
        "POST",
        "/v1/colonies/{c}/milestones/removal-preview",
        Some("TaskReadRequest"),
        "TaskReadReply",
        tasks(),
        &["milestones"],
    ),
    route("GET", "/v1/colonies/{c}/trails", None, "TrailPage", trails(), &["trail-runs"]),
    route(
        "POST",
        "/v1/colonies/{c}/trails",
        Some("TrailScriptRequest"),
        "SavedTrail",
        policy(Auth::Device, HUMAN_WRITE, Some(HumanRow), Some(TrailsRead)),
        &[],
    ),
    route("GET", "/v1/colonies/{c}/trails/{name}", None, "SavedTrail", trails(), &["trail-runs"]),
    route(
        "PUT",
        "/v1/colonies/{c}/trails/{name}",
        Some("SaveTrailRequest"),
        "SaveTrailReply",
        policy(Auth::Device, SAVED_MUTATE, Some(SelfOnly), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "DELETE",
        "/v1/colonies/{c}/trails/{name}",
        None,
        "SaveTrailReply",
        policy(Auth::Device, SAVED_MUTATE, Some(SelfOnly), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route("GET", "/v1/colonies/{c}/trails/{name}/tips", None, "TrailTipPage", trails(), &["trail-runs"]),
    route("GET", "/v1/colonies/{c}/trails/{name}/ratings", None, "TrailRatingPage", trails(), &["trail-runs"]),
    route(
        "POST",
        "/v1/colonies/{c}/trails/{name}/tips/{id}/retire",
        Some("TipRetireRequest"),
        "TrailTip",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route("GET", "/v1/colonies/{c}/trail-map", None, "TrailMapPage", trails(), &["trail-runs"]),
    route("GET", "/v1/colonies/{c}/trail-map/places/{place}", None, "TrailMapPlace", trails(), &["trail-runs"]),
    route("GET", "/v1/colonies/{c}/trail-map/proposals", None, "TrailMapProposalPage", trails(), &["trail-runs"]),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/edges",
        Some("TrailMapMarkRequest"),
        "TrailMapMarkReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/trail-map/edges/{id}",
        Some("TrailMapMarkRequest"),
        "TrailMapMarkReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/edges/{id}/pin",
        Some("TrailMapMarkRequest"),
        "TrailMapMarkReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/edges/{id}/ban",
        Some("TrailMapMarkRequest"),
        "TrailMapMarkReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/edges/{id}/unpin",
        Some("TrailMapMarkRequest"),
        "TrailMapMarkReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/trail-map/places/{place}",
        Some("TrailMapPlaceRequest"),
        "TrailMapPlaceReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/places/{place}/retire",
        Some("TrailMapPlaceActionRequest"),
        "TrailMapPlaceReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-map/places/{place}/restore",
        Some("TrailMapPlaceActionRequest"),
        "TrailMapPlaceReply",
        policy(Auth::Device, MAP_MUTATE, Some(HumanRow), Some(TrailsRead)),
        &["trail-runs"],
    ),
    route("GET", "/v1/colonies/{c}/trail-runs", None, "TrailRunPage", trails(), &["trail-runs"]),
    route("GET", "/v1/colonies/{c}/trail-runs/{id}", None, "TrailRun", trails(), &["trail-run:<id>"]),
    route("GET", "/v1/colonies/{c}/trail-runs/{id}/journal", None, "TrailJournalPage", trails(), &["trail-run:<id>"]),
    route("GET", "/v1/colonies/{c}/trail-runs/{id}/pending", None, "TrailRunPending", trails(), &["trail-run:<id>"]),
    route("GET", "/v1/colonies/{c}/trail-runs/{id}/children", None, "TrailRunPage", trails(), &["trail-run:<id>"]),
    route(
        "POST",
        "/v1/colonies/{c}/trail-runs/{id}/rate",
        Some("TrailRateRequest"),
        "TrailRateReply",
        policy(Auth::Device, RATE, Some(SelfOnly), Some(TrailsRead)),
        &["trail-run:<id>"],
    ),
    route("POST", "/v1/colonies/{c}/trail-runs", Some("TrailRequest"), "TrailReply", m(), &["trail-runs"]),
    route(
        "POST",
        "/v1/colonies/{c}/trail-runs/{id}/stop",
        Some("TrailRequest"),
        "TrailReply",
        m(),
        &["trail-run:<id>"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-runs/{id}/resume",
        Some("TrailRequest"),
        "TrailReply",
        m(),
        &["trail-run:<id>"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/trail-runs/{id}/credit",
        Some("TrailRequest"),
        "TrailReply",
        m(),
        &["trail-run:<id>"],
    ),
    route("GET", "/v1/colonies/{c}/ants", None, "ColonyPage", d(), &["colony"]),
    route("GET", "/v1/colonies/{c}/ants/moves", None, "MovePage", policy(Auth::Device, MOVE_READ, None, None), &[]),
    route("GET", "/v1/colonies/{c}/moves", None, "MovePage", policy(Auth::Device, MOVE_READ, None, None), &[]),
    route("GET", "/v1/colonies/{c}/ants/{name}", None, "ColonyEntry", d(), &["colony"]),
    route("GET", "/v1/colonies/{c}/ants/{name}/avatar", None, "AntIdentity", d(), &[]),
    route("GET", "/v1/colonies/{c}/ants/{name}/settings", None, "AntSharedSettings", d(), &[]),
    route(
        "PUT",
        "/v1/colonies/{c}/ants/{name}/avatar",
        Some("AvatarRequest"),
        "AntIdentity",
        policy(Auth::Device, HUMAN_WRITE, None, None),
        &[],
    ),
    route("GET", "/v1/colonies/{c}/ants/{name}/memories", None, "MemoriesReply", d(), &["colony"]),
    route(
        "GET",
        "/v1/colonies/{c}/ants/{name}/orders",
        None,
        "AdminOrderPage",
        policy(Auth::Device, &[Human, Admin, Server], None, None),
        &["admin:<machine>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/ants/{name}/queue",
        None,
        "AntQueue",
        policy(Auth::Device, &[Human, Admin], None, None),
        &[],
    ),
    route("GET", "/v1/colonies/{c}/humans", None, "HumanPage", d(), &["humans"]),
    route("GET", "/v1/colonies/{c}/humans/{name}", None, "HumanEntry", d(), &["humans"]),
    route("GET", "/v1/colonies/{c}/identities", None, "IdentityPage", d(), &["identities"]),
    route(
        "POST",
        "/v1/colonies/{c}/ants/{name}/orders/{id}/repeat",
        None,
        "AdminOutcome",
        policy(Auth::Device, ADMIN, Some(SelfOnly), Some(Capability::Admin)),
        &["admin:<machine>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/assistants/{human}",
        None,
        "AssistantStanding",
        policy(Auth::Device, GRANT_READ, None, None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/humans/{human}/assistant",
        None,
        "AssistantGrant",
        policy(Auth::Device, GRANT_READ, None, None),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/humans/{human}/assistant",
        Some("AssistantGrant"),
        "AssistantGrant",
        policy(Auth::Device, HUMAN_WRITE, Some(HumanRow), None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/humans/{human}/assistant/pre-allow",
        None,
        "PreAllow",
        policy(Auth::Device, GRANT_READ, None, None),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/humans/{human}/assistant/pre-allow",
        Some("PreAllow"),
        "PreAllow",
        policy(Auth::Device, HUMAN_WRITE, Some(HumanRow), None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/humans/{human}/assistant/confirmations",
        None,
        "Confirmations",
        policy(Auth::Device, GRANT_READ, None, None),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/humans/{human}/assistant/confirmations",
        Some("Confirmations"),
        "Confirmations",
        policy(Auth::Device, HUMAN_WRITE, Some(HumanRow), None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/humans/{human}/assistant/held",
        None,
        "AssistantHeld",
        policy(Auth::Device, HELD_READ, Some(HumanRow), None),
        &[],
    ),
    route("GET", "/v1/colonies/{c}/spend", None, "SpendPage", policy(Auth::Device, SPEND, None, None), &[]),
    route("GET", "/v1/colonies/{c}/spend/{ant}", None, "SpendPage", policy(Auth::Device, SPEND, None, None), &[]),
    route("GET", "/v1/colonies/{c}/teams", None, "TeamDirectory", d(), &["teams"]),
    route(
        "POST",
        "/v1/colonies/{c}/teams",
        Some("TeamAdminRequest"),
        "TeamAdminReply",
        policy(Auth::Device, &[Human, Admin, Web, AssistantOf, Ant, Keeper, Server], Some(SelfOnly), Some(TeamsWrite)),
        &["teams"],
    ),
    route("GET", "/v1/colonies/{c}/teams/repair", None, "TeamAdminOutcome", d(), &["teams"]),
    route(
        "POST",
        "/v1/colonies/{c}/teams/repair",
        Some("TeamAdminRequest"),
        "TeamAdminReply",
        policy(Auth::Device, &[Human, Admin, Web], Some(SelfOnly), Some(TeamsWrite)),
        &["teams"],
    ),
    route("GET", "/v1/colonies/{c}/machines", None, "MachinePage", d(), &["colony"]),
    route("GET", "/v1/colonies/{c}/settings", None, "ColonySettings", d(), &["colony"]),
    route("PUT", "/v1/colonies/{c}/settings", Some("ColonySettings"), "ColonySettings", w(), &["colony"]),
    route(
        "POST",
        "/v1/colonies/{c}/admin-orders",
        Some("AdminOrder"),
        "AdminOutcome",
        policy(Auth::Device, ADMIN, Some(SelfOnly), Some(Capability::Admin)),
        &["admin:<machine>"],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/admin-orders/{id}",
        None,
        "AdminOutcome",
        policy(Auth::Device, &[Human, Admin, Server], None, None),
        &["admin:<machine>"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/revocations",
        Some("DeviceRevocation"),
        "DeviceRevocation",
        policy(Auth::Device, INTERNAL, Some(ServerRow), Some(Revocations)),
        &["revocations"],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/forge/events",
        Some("ForgeEvent"),
        "ForgeEvent",
        policy(Auth::Device, &[Forge, Server], Some(ServerRow), Some(Capability::Forge)),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/forge/state/{key}",
        Some("ForgeState"),
        "ForgeState",
        policy(Auth::Device, &[Forge, Server], Some(ServerRow), Some(Capability::Forge)),
        &[],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/registrations",
        Some("RegistrationRequest"),
        "RegistrationCreated",
        policy(Auth::None, &[], None, None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/registrations/{id}",
        None,
        "RegistrationPoll",
        policy(Auth::None, &[], None, None),
        &[],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/registrations/{id}/redeem",
        Some("WebRedemption"),
        "WebCredentials",
        policy(Auth::WebRedemption, &[], None, None),
        &[],
    ),
    route(
        "GET",
        "/v1/colonies/{c}/registrations",
        None,
        "RegistrationPage",
        policy(Auth::Device, &[Human, Admin, Web, Server], None, None),
        &[],
    ),
    route(
        "POST",
        "/v1/colonies/{c}/registrations/{id}/decision",
        Some("RegistrationDecision"),
        "RegistrationDecisionReply",
        policy(Auth::Device, &[Human, Admin, Web, Server], Some(SelfOnly), None),
        &[],
    ),
    route("POST", "/v1/colonies/{c}/renewals", Some("RenewRequest"), "RenewReply", wm(), &[]),
    route(
        "GET",
        "/v1/colonies/{c}/device-keys",
        None,
        "DeviceKeyPage",
        policy(Auth::Device, &[Human, Admin, AssistantOf, Ant, Server], None, Some(DeviceKeysRead)),
        &[],
    ),
    route(
        "PUT",
        "/v1/colonies/{c}/device-keys/{human}/{device}",
        Some("DeviceEntry"),
        "DeviceEntry",
        policy(Auth::Device, &[Human, Admin, AssistantOf, Ant, Server], Some(SelfOnly), Some(DeviceKeysWrite)),
        &[],
    ),
];

/// Find an exact route template.
pub fn route_for(method: &str, path: &str) -> Option<&'static Route> {
    ROUTES.iter().find(|r| r.method == method && r.path == path)
}

/// Find a route for a concrete request path; the static template is also accepted.
pub fn find(method: &str, path: &str) -> Option<&'static Route> {
    if let Some(r) = route_for(method, path) {
        return Some(r);
    }
    let path = path.split('?').next()?;
    let matches = |r: &&Route| {
        r.method == method
            && r.path
                .split('/')
                .zip(path.split('/'))
                .all(|(a, b)| a == b || (a.starts_with('{') && a.ends_with('}') && !b.is_empty()))
            && r.path.split('/').count() == path.split('/').count()
    };
    ROUTES.iter().filter(matches).max_by_key(|r| r.path.split('/').filter(|part| !part.starts_with('{')).count())
}
