//! Hosted person identities and signed accounts directory records.

use crate::{PermissionsVersion, UserId};
use chrono::{DateTime, Utc};
use data_encoding::BASE64URL_NOPAD;
use nkeys::{KeyPair, KeyPairType};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub mod reserved;

pub const PERSON_TAG: &str = "ants-person:";
pub const ACCOUNTS_ONLY_TAG: &str = "ants-accounts-only";
pub const ACCOUNTS_RECORD_VERSION: u32 = 1;
pub const ACCOUNTS_RECORD_CONTEXT: &str = "ants-accounts-record-v1";

/// Immutable UUIDv7 in lowercase hyphenated form.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct PersonId(#[serde(deserialize_with = "parse_id")] Uuid);

fn parse_id<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Uuid, D::Error> {
    String::deserialize(d)?.parse::<PersonId>().map(|id| id.0).map_err(serde::de::Error::custom)
}

impl std::str::FromStr for PersonId {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s)
            .ok()
            .filter(|id| id.get_version_num() == 7 && id.get_variant() == uuid::Variant::RFC4122 && id.to_string() == s)
            .map(Self)
            .ok_or("expected canonical UUIDv7")
    }
}

impl std::fmt::Display for PersonId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PersonId {
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

pub fn is_accounts_only<'a>(tags: impl IntoIterator<Item = &'a str>) -> bool {
    tags.into_iter().any(|tag| tag.eq_ignore_ascii_case(ACCOUNTS_ONLY_TAG))
}

pub struct PersonTag;
impl PersonTag {
    pub fn tag(id: &PersonId) -> String {
        format!("{PERSON_TAG}{id}")
    }
    pub fn from_tags<'a>(tags: impl IntoIterator<Item = &'a str>) -> Option<PersonId> {
        let mut ids = tags.into_iter().filter_map(|tag| {
            let (prefix, value) = tag.split_at_checked(PERSON_TAG.len())?;
            prefix.eq_ignore_ascii_case(PERSON_TAG).then_some(value)
        });
        let id = ids.next()?.to_ascii_lowercase().parse().ok()?;
        ids.next().is_none().then_some(id)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ColonyKind {
    Personal,
    Team,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ColonyRole {
    Owner,
    Member,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ColonyState {
    Active,
    Deleted,
    Departed,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DepartureReason {
    Deleted,
    Departed,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandleState {
    Active,
    Deleted,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ColonyEvent {
    ColonyCreated { colony: String, name: String, kind: ColonyKind },
    ColonyDeleted { colony: String, name: String, reason: DepartureReason },
    MembershipChanged { colony: String, name: String, members: Vec<ColonyMember> },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PersonEvent {
    PersonDeleted { person_id: PersonId, handle: String },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServiceEvent {
    ServiceCredsIssued(ServiceCreds),
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ColonyCredentials {
    pub colony: String,
    pub name: String,
    pub kind: ColonyKind,
    pub role: ColonyRole,
    pub hub_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js_domain: Option<String>,
    pub user_jwt: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct HandleEntry {
    pub handle: String,
    pub person_id: PersonId,
    pub state: HandleState,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ColonyMember {
    pub person_id: PersonId,
    pub name: UserId,
    pub role: ColonyRole,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ColonyMembership {
    pub colony: String,
    pub name: String,
    pub kind: ColonyKind,
    pub members: Vec<ColonyMember>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(rename = "AccountColonyEntry")]
pub struct ColonyEntry {
    pub colony: String,
    pub name: String,
    pub kind: ColonyKind,
    pub state: ColonyState,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(rename = "ServiceCredentials")]
pub struct ServiceCreds {
    pub service_id: String,
    pub colony: String,
    pub name: String,
    pub user_key: String,
    pub jwt: String,
    pub permissions_version: PermissionsVersion,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SignedRecord<T> {
    pub version: u32,
    pub signer: String,
    pub seq: u64,
    pub issued_at: DateTime<Utc>,
    pub payload: T,
    pub signature: String,
}

#[derive(Debug, thiserror::Error)]
pub enum AccountsRecordError {
    #[error("unsupported accounts record version")]
    Version,
    #[error("entity sequence starts at one")]
    Sequence,
    #[error("expected a user public key")]
    Signer,
    #[error("untrusted accounts signer")]
    Unpinned,
    #[error("invalid accounts signature")]
    Signature,
    #[error("invalid accounts record JSON")]
    Encoding(#[from] serde_json::Error),
}

fn canonical_bytes(unsigned: &Value) -> Vec<u8> {
    format!("{ACCOUNTS_RECORD_CONTEXT}\n{}", crate::canonical_json(unsigned)).into_bytes()
}

fn verify_value(mut value: Value, pinned_keys: &[&str]) -> Result<Value, AccountsRecordError> {
    use AccountsRecordError as Error;
    if value["version"].as_u64() != Some(ACCOUNTS_RECORD_VERSION.into()) {
        return Err(Error::Version);
    }
    if value["seq"].as_u64().unwrap_or_default() == 0 {
        return Err(Error::Sequence);
    }
    let signer = value["signer"].as_str().ok_or(Error::Signer)?;
    let key = KeyPair::from_public_key(signer).map_err(|_| Error::Signer)?;
    if key.key_pair_type() != KeyPairType::User {
        return Err(Error::Signer);
    }
    if !pinned_keys.contains(&signer) {
        return Err(Error::Unpinned);
    }
    let signature = value.as_object_mut().and_then(|map| map.remove("signature")).ok_or(Error::Signature)?;
    let bytes =
        BASE64URL_NOPAD.decode(signature.as_str().ok_or(Error::Signature)?.as_bytes()).map_err(|_| Error::Signature)?;
    key.verify(&canonical_bytes(&value), &bytes).map_err(|_| Error::Signature)?;
    value["signature"] = signature;
    Ok(value)
}

impl<T: serde::de::DeserializeOwned> SignedRecord<T> {
    /// Authenticate all fields before decoding the payload, including fields unknown to this reader.
    pub fn verify_slice(bytes: &[u8], pinned_keys: &[&str]) -> Result<Self, AccountsRecordError> {
        let value = verify_value(serde_json::from_slice(bytes)?, pinned_keys)?;
        Ok(serde_json::from_value(value)?)
    }
}

impl<T: Serialize> SignedRecord<T> {
    /// Sign a change using the entity's sequence across signer rotations.
    pub fn sign(key: &KeyPair, seq: u64, issued_at: DateTime<Utc>, payload: T) -> Result<Self, AccountsRecordError> {
        if key.key_pair_type() != KeyPairType::User {
            return Err(AccountsRecordError::Signer);
        }
        if seq == 0 {
            return Err(AccountsRecordError::Sequence);
        }
        let mut record = Self {
            version: ACCOUNTS_RECORD_VERSION,
            signer: key.public_key(),
            seq,
            issued_at,
            payload,
            signature: String::new(),
        };
        let signature = key.sign(&record.signing_bytes()?).map_err(|_| AccountsRecordError::Signature)?;
        record.signature = BASE64URL_NOPAD.encode(&signature);
        Ok(record)
    }

    /// Domain-separated canonical envelope excluding the signature.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, AccountsRecordError> {
        let mut value = serde_json::to_value(self)?;
        value.as_object_mut().expect("record is a struct").remove("signature");
        Ok(canonical_bytes(&value))
    }

    /// Verify a locally constructed record.
    ///
    /// Always use `verify_slice` on incoming bytes. Typed decoding can normalize
    /// timestamps, collapse explicit nulls into absent fields and discard unknown fields.
    pub fn verify(&self, pinned_keys: &[&str]) -> Result<(), AccountsRecordError> {
        verify_value(serde_json::to_value(self)?, pinned_keys)?;
        Ok(())
    }
}
