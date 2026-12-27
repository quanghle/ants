//! Registration receipts, approval and the distinct web redemption proof.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The HTTP registration operation relayed intact from ants-server to the account-key signer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationCall {
    pub colony: String,
    pub method: String,
    pub path: String,
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: Vec<u8>,
}

/// The signer owns registration state and answers on a service-only reply subject.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

impl RegistrationResponse {
    pub fn json(status: u16, value: impl Serialize) -> Self {
        Self { status, body: serde_json::to_vec(&value).expect("registration response serializes") }
    }
}

/// A web registration names no recipient or device encryption key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebRegistration {
    pub name: crate::UserId,
    pub public_key: String,
    #[serde(deserialize_with = "web_flag_value")]
    #[schemars(schema_with = "web_flag")]
    pub web: bool,
}

fn web_flag_value<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    if bool::deserialize(deserializer)? {
        Ok(true)
    } else {
        Err(serde::de::Error::custom("web registration requires web: true"))
    }
}

fn web_flag(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    serde_json::from_value(serde_json::json!({"const":true})).expect("constant schema")
}

impl WebRegistration {
    /// The web flag is part of the immutable registration, never a native sealed login.
    pub fn is_web(&self) -> bool {
        self.web
    }
}

/// Web and native creation share a route, but not their reply or proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum RegistrationRequest {
    Web(WebRegistration),
    Native(NativeRegistration),
}

impl<'de> Deserialize<'de> for RegistrationRequest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        if value.get("web") == Some(&serde_json::Value::Bool(true)) {
            serde_json::from_value(value).map(Self::Web)
        } else {
            serde_json::from_value(value).map(Self::Native)
        }
        .map_err(serde::de::Error::custom)
    }
}

/// Native registration keeps the login wire and adds an explicit admin grant request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NativeRegistration {
    #[serde(flatten)]
    pub request: crate::LoginRequest,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub admin: bool,
}

impl NativeRegistration {
    /// The key's existing login signature, or a distinct domain when it explicitly requests admin.
    pub fn signed(&self) -> Vec<u8> {
        let signed = self.request.signed();
        if self.admin { [b"ants-api-registration-admin-v1\n".as_slice(), &signed].concat() } else { signed }
    }
}

/// The opaque registration id binds creation, polling and decisions; polling reports a state while available.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegistrationPoll {
    pub id: String,
    #[serde(flatten)]
    pub state: RegistrationState,
}

/// Creation returns the opaque id and pending state for both native and web requests, including identical retries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegistrationCreated {
    pub id: String,
    pub state: RegistrationPendingState,
}

/// The only state returned by creation; later states are returned by polling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RegistrationPendingState {
    Pending,
}

/// The privilege an approver sees and the signer binds to the immutable registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RegistrationPrivilege {
    Device,
    Web,
    Admin,
}

/// A pending registration for an authenticated approver, never the sealed polling answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegistrationPending {
    pub id: String,
    pub colony: String,
    pub name: crate::UserId,
    pub public_key: String,
    /// SHA-256 of the public NKey's UTF-8 spelling, in lowercase hex, for display and comparison.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xkey: Option<crate::DeviceKey>,
    pub privilege: RegistrationPrivilege,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<RegistrationGithub>,
}

/// The GitHub identity verified for an outside-policy registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegistrationGithub {
    pub id: u64,
    pub login: String,
}

/// The pending registrations visible to an authenticated member.
pub type RegistrationPage = super::Page<RegistrationPending>;

impl RegistrationPending {
    /// The display fingerprint of a target public NKey.
    pub fn key_fingerprint(public_key: &str) -> String {
        use sha2::{Digest, Sha256};
        data_encoding::HEXLOWER.encode(&Sha256::digest(public_key.as_bytes()))
    }

    /// Bind the visible target and requested privilege to the signer-issued registration id.
    pub fn new(id: String, colony: String, request: RegistrationRequest) -> Self {
        match request {
            RegistrationRequest::Web(request) => Self {
                id,
                colony,
                name: request.name,
                fingerprint: Some(Self::key_fingerprint(&request.public_key)),
                public_key: request.public_key,
                xkey: None,
                privilege: RegistrationPrivilege::Web,
                label: None,
                github: None,
            },
            RegistrationRequest::Native(NativeRegistration { request, admin }) => Self {
                id,
                colony,
                name: request.name,
                fingerprint: Some(Self::key_fingerprint(&request.public_key)),
                public_key: request.public_key,
                xkey: request.xkey,
                privilege: if admin { RegistrationPrivilege::Admin } else { RegistrationPrivilege::Device },
                label: request.label,
                github: None,
            },
        }
    }
}

/// Unsigned polling never returns credentials; only a native terminal answer is sealed. A web refusal exposes its
/// reason until expiry; an expired retained registration or a redeemed web registration instead returns 410.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum RegistrationState {
    Pending,
    Native { reply: crate::LoginReply },
    Approved { challenge: String, expires_at: i64 },
    Refused { reason: String },
}

/// The privilege that an ordinary approval can explicitly grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NonAdminGrant {
    #[serde(alias = "human")]
    Device,
    Web,
}

/// Admin is granted only through the separate confirmation step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AdminGrant {
    Admin,
}

/// The pending key signs this proof; it is not a device JWT signature.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebRedemption {
    pub challenge: String,
    pub signature: String,
}

/// Only a one-shot proof returns the colony-signed web JWT.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebCredentials {
    pub jwt: String,
}

/// The decision is relayed unchanged and bound to the immutable registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegistrationDecision {
    pub id: String,
    #[serde(flatten)]
    pub decision: RegistrationDecisionKind,
}

/// Ordinary approval, refusal, and the two explicit admin confirmation steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "decision", rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum RegistrationDecisionKind {
    Approve { grant: NonAdminGrant },
    Refuse { reason: String },
    RequestAdmin { grant: AdminGrant },
    ConfirmAdmin { grant: AdminGrant, challenge: String, proof: serde_json::Value },
}

/// The challenge is bound to the initiating approver and immutable registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegistrationChallenge {
    pub colony: String,
    pub human: crate::UserId,
    pub device: String,
    pub id: String,
    pub name: crate::UserId,
    pub public_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xkey: Option<crate::DeviceKey>,
    pub grant: AdminGrant,
    pub challenge: String,
    pub expires_at: DateTime<Utc>,
}

/// Ordinary decisions are recorded; admin requests return their single-use challenge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum RegistrationDecisionReply {
    Accepted { id: String },
    Challenge { challenge: RegistrationChallenge },
}

impl RegistrationDecision {
    /// Web approvers may approve only non-admin devices; admin grants need a non-web approver.
    pub fn allows(web: bool, admin: bool) -> bool {
        !web || !admin
    }
}

/// The exact proof rebuilt from immutable state by the signer, without a trailing newline.
pub fn registration_signing_bytes(
    colony: &str,
    id: &str,
    human: &str,
    key: &str,
    challenge: &str,
    expiry: DateTime<Utc>,
) -> Option<Vec<u8>> {
    let expiry = expiry.timestamp().to_string();
    let fields = ["ants-web-registration-v1", colony, id, human, "web", key, challenge, &expiry];
    if fields.iter().any(|field| field.contains(['\n', '\r'])) {
        return None;
    }
    Some(fields.join("\n").into_bytes())
}
