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

pub use crate::ChannelWrite;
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
const RELEASE_PROTOCOL: u32 = 1;
/// The wire contract for the released build, or the next protocol in a test-only build.
pub const PROTOCOL: u32 = if cfg!(feature = "test-protocol-next") { test_protocol() } else { RELEASE_PROTOCOL };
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

const fn test_protocol() -> u32 {
    let Some(value) = option_env!("ANTS_PROTOCOL") else { return RELEASE_PROTOCOL + 1 };
    let mut number = 0;
    let mut index = 0;
    while index < value.len() {
        let digit = match value.as_bytes()[index] {
            b'0' => 0,
            b'1' => 1,
            b'2' => 2,
            b'3' => 3,
            b'4' => 4,
            b'5' => 5,
            b'6' => 6,
            b'7' => 7,
            b'8' => 8,
            b'9' => 9,
            _ => panic!("ANTS_PROTOCOL must be a decimal protocol"),
        };
        number = number * 10 + digit;
        index += 1;
    }
    assert!(index != 0 && number == RELEASE_PROTOCOL + 1, "ANTS_PROTOCOL must be exactly the next protocol");
    number
}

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

/// One event of a task's log and the stored stream sequence of its record.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TaskHistoryItem {
    #[schemars(range(min = 1))]
    pub seq: u64,
    pub event: crate::TaskEvent,
}

impl From<(u64, crate::TaskEvent)> for TaskHistoryItem {
    fn from((seq, event): (u64, crate::TaskEvent)) -> Self {
        Self { seq, event }
    }
}

impl From<TaskHistoryItem> for (u64, crate::TaskEvent) {
    fn from(item: TaskHistoryItem) -> Self {
        (item.seq, item.event)
    }
}

/// A task and its stored revision, with a page of sequenced events, oldest first.
/// `events` is the task history reader's alias of `items`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TaskHistoryPage {
    pub task: crate::Task,
    pub last: u64,
    #[serde(default)]
    pub items: Vec<TaskHistoryItem>,
    #[serde(default)]
    pub events: Vec<(u64, crate::TaskEvent)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// An edge as the shared map listing ranks it, with its selector and weighted worked share.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapEdge {
    #[serde(flatten)]
    pub summary: crate::EdgeSummary,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
}

/// The map's edges and human retirements; `edges` and `items` contain the same ranked page.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapPage {
    pub items: Vec<TrailMapEdge>,
    pub edges: Vec<TrailMapEdge>,
    pub retired: Vec<crate::PlaceRetired>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// A place selector accepts its wire object or its `trail@waypoint` spelling; `start` means no from place.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum TrailMapSelector {
    Place(crate::Place),
    Name(String),
}

impl TrailMapSelector {
    pub fn place(&self) -> Option<crate::Place> {
        match self {
            Self::Place(place) => Some(place.clone()),
            Self::Name(name) => name.parse().ok(),
        }
    }

    pub fn from(&self) -> Option<Option<crate::Place>> {
        if matches!(self, Self::Name(name) if name == "start") { Some(None) } else { self.place().map(Some) }
    }
}

/// The explicit edge of a map request, with object or string place selectors.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapEdgeSelector {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<TrailMapSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    pub to: TrailMapSelector,
}

/// Select a map edge by id in the path, or explicitly by `edge` or `to` (and optional `from` and `outcome`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapMarkRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<TrailMapEdgeSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<TrailMapSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<TrailMapSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<crate::EdgeMark>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "reason")]
    pub why: Option<String>,
}

/// The mark now stored for an edge; none means it was unpinned.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapMarkReply {
    pub edge: crate::MapEdge,
    pub id: String,
    pub mark: Option<crate::MapMark>,
}

/// Retire a saved place, or restore it with `retired: false`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapPlaceRequest {
    pub retired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "reason")]
    pub why: Option<String>,
}

/// The action supplies the retirement state when omitted; an explicit value must agree with it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapPlaceActionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "map_retired")]
    #[schemars(schema_with = "map_retired_schema")]
    pub retired: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "reason")]
    pub why: Option<String>,
}

fn map_retired<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    <bool as serde::Deserialize>::deserialize(deserializer).map(Some)
}

fn map_retired_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    <bool as schemars::JsonSchema>::json_schema(generator)
}

/// The retirement now stored for a place; none means it was restored.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapPlaceReply {
    pub place: crate::Place,
    pub retired: Option<crate::PlaceRetired>,
}

/// The calls of a run still waiting, queued for room, or holding a route change; never the opaque interpreter session.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailRunPending {
    pub pending: Vec<crate::PendingCall>,
    pub queued: Vec<crate::QueuedCall>,
    #[serde(default)]
    pub changes: Vec<crate::HeldChange>,
}

/// A saved place's description, its live fork tips and the dream proposals touching it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapPlace {
    pub place: crate::Place,
    pub description: String,
    pub tips: Vec<crate::TrailTip>,
    pub proposals: Vec<TrailMapProposal>,
}

/// A dream proposal, with its ant and dream as well as the wire proposal.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailMapProposal {
    pub ant: crate::UserId,
    pub dream: u64,
    #[serde(flatten)]
    pub proposal: crate::MapProposal,
}

/// A conductor's rating of the saved trails its own run took.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailRateRequest {
    pub id: uuid::Uuid,
    pub outcome: crate::RatingOutcome,
    pub task: String,
    pub why: String,
}

/// A script the service checks without running, saved under its meta name unless `name` is supplied.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailScriptRequest {
    pub script: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<crate::TrailName>,
}

/// The trails rated by a run, and those it took that are no longer saved.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TrailRateReply {
    pub run: crate::RunId,
    pub trails: Vec<crate::TrailName>,
    pub unsaved: Vec<crate::TrailName>,
}

/// An optional writer disambiguates a tip id shared by several ants.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TipRetireRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<crate::UserId>,
}

/// The trail runs and steps reporting on a thread, in the order their shared read discovers the threads.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTrailRuns {
    pub items: Vec<ThreadTrailRunsItem>,
}

/// A thread's runs and steps, including an empty root and the step the root is the own thread of when known.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTrailRunsItem {
    pub thread: crate::ThreadId,
    pub runs: Vec<ThreadTrailRun>,
    pub steps: Vec<ThreadTrailStep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_of: Option<ThreadTrailStepOf>,
}

/// A run reporting on a thread, as the shared client presents it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTrailRun {
    pub run: crate::RunId,
    pub conductor: crate::UserId,
    pub trail: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub first_call: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<crate::TrailParent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<crate::RunEnd>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued: Vec<Option<String>>,
    pub started_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<chrono::DateTime<chrono::Utc>>,
    pub told_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moves: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<crate::NavigationWait>,
}

/// A call's step on its own thread, with the latest stage its conductor's records give.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTrailStep {
    pub run: crate::RunId,
    pub conductor: crate::UserId,
    pub call: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub to: crate::UserId,
    pub thread: crate::ThreadId,
    pub stage: crate::StepStage,
    pub at: chrono::DateTime<chrono::Utc>,
}

/// The step a thread is the own thread of, and the thread its run reports on.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTrailStepOf {
    pub run: crate::RunId,
    pub conductor: crate::UserId,
    pub trail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub thread: crate::ThreadId,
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
    /// When the stream stored the message, when the history route supplies it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A dead letter with its stream sequence, used by replay and drop.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct DeadLetterRow {
    #[schemars(range(min = 1))]
    pub seq: u64,
    #[serde(flatten)]
    pub dead: crate::DeadLetter,
}

/// A page of dead letters, oldest first.
pub type DeadLetterPage = Page<DeadLetterRow>;

/// The machine records and, when known, the machine holding the account key.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct MachinePage {
    pub items: Vec<crate::MachineRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_holder: Option<crate::AccountHolder>,
}

/// An ant's public shared settings; an unverified record is shown but never used as an expectation.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct AntSharedSettings {
    pub record: Option<crate::SharedSettings>,
    pub unverified: Option<String>,
}

/// The messages waiting for an ant, or no daemon answered within five seconds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AntQueue {
    Read { waiting: Vec<crate::Waiting>, more: usize },
    Unanswered,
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

/// The grant as verified for the colony, including whether its signing device was since revoked.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct AssistantStanding {
    pub human: crate::UserId,
    pub assistant: Option<crate::UserId>,
    pub verified: bool,
    pub signer_revoked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<crate::DeviceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealing: Option<crate::SealingDevice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant: Option<crate::AssistantGrant>,
}

/// The pending decisions and admin orders an assistant made for its human.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct AssistantHeld {
    pub orders: Vec<crate::AdminOrder>,
    pub decisions: Vec<AssistantDecision>,
}

/// A decision held on a tool request until its human confirms it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct AssistantDecision {
    pub assistant: crate::UserId,
    pub act: crate::Act,
    pub request: crate::ApprovalRequest,
    pub sent_at: chrono::DateTime<chrono::Utc>,
}

/// An assistant's decision for its human, held until the human consents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldAct {
    pub human: crate::UserId,
    pub assistant: crate::UserId,
    pub verdict: crate::Verdict,
    pub sent_at: chrono::DateTime<chrono::Utc>,
}

impl HeldAct {
    pub fn act(&self, request: &crate::ApprovalRequest) -> crate::Act {
        crate::Act::Decision { ant: request.ant.clone(), request_id: request.id, verdict: self.verdict }
    }
}

/// Spend caps; None is no cap.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize)]
pub struct Caps {
    pub thread_tokens: Option<u64>,
    pub thread_cost: Option<f64>,
    pub daily_tokens: Option<u64>,
    pub daily_cost: Option<f64>,
}

/// Tokens and cost in a UTC day or since a human's last message on a thread.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Spent {
    pub tokens: u64,
    pub cost: f64,
}

/// What an ant spent in one UTC day.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct SpendDay {
    pub day: String,
    pub spent: Spent,
}

/// What an ant spent on a thread since a human's last message.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct SpendThread {
    pub thread: crate::ThreadId,
    pub spent: Spent,
}

/// An ant's daily spend and total, and its threads when an ant is selected.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct SpendReport {
    pub ant: crate::UserId,
    pub days: Vec<SpendDay>,
    pub total: Spent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threads: Option<Vec<SpendThread>>,
}

/// Spend on one thread since a human's last message and in all.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadSpendReport {
    pub ant: crate::UserId,
    pub thread: crate::ThreadId,
    pub spent: Spent,
    pub total: Spent,
}

/// Daily ant reports or reports for a thread, never mixed in one response.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum SpendPage {
    Days(Page<SpendReport>),
    Thread(Page<ThreadSpendReport>),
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

/// The raw wire body of a thread-state entity, selected by its key; an event does not wrap it in [`ThreadState`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum ThreadStateBody {
    Reminders(crate::Reminders),
    Snoozes(crate::ThreadSnoozes),
    Marks(crate::ThreadMarks),
    Done(crate::ThreadDone),
    Title(crate::ThreadTitle),
    Summary(crate::ThreadSummary),
}

/// The reactions to each requested, readable message; a readable message with no reactions has an empty list.
pub type MessageReactions = std::collections::BTreeMap<uuid::Uuid, Vec<crate::Reacted>>;

/// Most message IDs in one reactions GET; larger lists are batched.
pub const MAX_REACTION_MESSAGES: usize = 100;

/// A link to a thread passed from one user to another, and the thread of the message that passed it on.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadLink {
    pub from: crate::UserId,
    pub to: crate::UserId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<crate::ThreadId>,
}

/// Shared metadata of a thread. Missing values are not an error on the aggregate read.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadMetadata {
    pub thread_id: crate::ThreadId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<crate::ThreadTitle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<crate::ThreadSummary>,
}

/// A thread in the list, from the stored messages the caller can read.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadListItem {
    pub thread_id: crate::ThreadId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<crate::UserId>,
    pub users: Vec<crate::UserId>,
    pub channels: Vec<crate::ChannelId>,
    pub first_at: chrono::DateTime<chrono::Utc>,
    pub last_at: chrono::DateTime<chrono::Utc>,
    pub messages: u64,
    pub opening: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalated: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<crate::ThreadTitle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<ThreadTitleSuggestion>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub archived: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub new_activity: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done: Option<crate::ThreadDone>,
}

/// The first title an ant suggested on a thread, in the stored messages the reader can see.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ThreadTitleSuggestion {
    pub ant: crate::UserId,
    pub text: String,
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

impl std::ops::AddAssign for Spent {
    fn add_assign(&mut self, other: Self) {
        self.tokens += other.tokens;
        self.cost += other.cost;
    }
}
