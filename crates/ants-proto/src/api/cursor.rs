//! Authenticated, opaque CBOR cursors. The browser never decodes one.

use std::collections::BTreeMap;

use data_encoding::BASE64URL_NOPAD;
use hmac::{Hmac, KeyInit, Mac};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;

use super::{MAX_SCOPES, Scope};

/// A principal's kind, name and device, not its renewable JWT.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CursorPrincipal {
    pub kind: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
}

/// Where a position comes from. The incarnation is the source generation, distinct from the restore epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CursorSource {
    pub kind: String,
    pub incarnation: String,
}

/// The source and its position; status and presence have no position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub pos: u64,
    pub source: CursorSource,
}

/// CBOR map key order is canonical (length then lexicographic), independent of the input order.
fn ordered_map<S: serde::Serializer>(map: &BTreeMap<String, Position>, serializer: S) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeMap;
    let mut entries: Vec<_> = map.iter().collect();
    entries.sort_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then(a.cmp(b)));
    let mut target = serializer.serialize_map(Some(entries.len()))?;
    for (key, value) in entries {
        target.serialize_entry(key, value)?;
    }
    target.end()
}

/// Colony cursor, signed under the store's incarnation, colony and principal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub v: u32,
    pub epoch: u64,
    pub colony: String,
    #[serde(serialize_with = "ordered_map")]
    pub scopes: BTreeMap<String, Position>,
    pub server: String,
    pub principal: CursorPrincipal,
}

/// Hosted directory cursor: distinct namespace, host, service and reader bindings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HostCursor {
    pub v: u32,
    pub host: String,
    pub epoch: u64,
    pub reader: String,
    #[serde(serialize_with = "ordered_map")]
    pub scopes: BTreeMap<String, Position>,
    pub server: String,
    pub service: String,
    pub namespace: String,
}

/// A malformed, foreign, or unauthenticated cursor never exposes which validation failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid cursor")]
pub struct CursorError;

/// The codec for the service; the key never leaves its recovery store.
#[derive(Clone)]
pub struct CursorCodec {
    keys: Vec<Vec<u8>>,
}

impl CursorCodec {
    pub const VERSION: u32 = 1;
    /// `keys` is current key first, then overlapping prior keys; empty/short keys are refused.
    pub fn new(keys: &[&[u8]]) -> Result<Self, CursorError> {
        if keys.is_empty() || keys.iter().any(|key| key.len() < 32) {
            return Err(CursorError);
        }
        Ok(Self { keys: keys.iter().map(|key| key.to_vec()).collect() })
    }

    pub fn colony(&self, cursor: &Cursor) -> Result<String, CursorError> {
        self.encode(cursor)
    }
    pub fn host(&self, cursor: &HostCursor) -> Result<String, CursorError> {
        if cursor.namespace != "host" {
            return Err(CursorError);
        }
        self.encode(cursor)
    }

    fn encode<T: Serialize>(&self, cursor: &T) -> Result<String, CursorError> {
        let bytes = minicbor_serde::to_vec(cursor).map_err(|_| CursorError)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.keys[0]).map_err(|_| CursorError)?;
        mac.update(&bytes);
        let tag = mac.finalize().into_bytes();
        let mut wire = bytes;
        wire.extend_from_slice(&tag);
        Ok(BASE64URL_NOPAD.encode(&wire))
    }

    pub fn decode_colony(
        &self,
        token: &str,
        server: &str,
        colony: &str,
        principal: &CursorPrincipal,
    ) -> Result<Cursor, CursorError> {
        let cursor: Cursor = self.decode(token)?;
        if cursor.v != Self::VERSION
            || cursor.server != server
            || cursor.colony != colony
            || &cursor.principal != principal
            || cursor.principal.name.is_empty()
            || cursor.principal.kind.is_empty()
            || cursor.scopes.contains_key("accounts-directory")
            || !valid_scopes(&cursor.scopes)
        {
            return Err(CursorError);
        }
        Ok(cursor)
    }

    pub fn decode_host(
        &self,
        token: &str,
        server: &str,
        host: &str,
        service: &str,
        reader: &str,
    ) -> Result<HostCursor, CursorError> {
        let cursor: HostCursor = self.decode(token)?;
        if cursor.v != Self::VERSION
            || cursor.namespace != "host"
            || cursor.server != server
            || cursor.host != host
            || cursor.service != service
            || cursor.reader != reader
            || cursor.scopes.len() != 1
            || !cursor.scopes.contains_key("accounts-directory")
            || !valid_scopes(&cursor.scopes)
        {
            return Err(CursorError);
        }
        Ok(cursor)
    }

    fn decode<T: DeserializeOwned + Serialize>(&self, token: &str) -> Result<T, CursorError> {
        if token.len() > 16_384 || token.is_empty() {
            return Err(CursorError);
        }
        let wire = BASE64URL_NOPAD.decode(token.as_bytes()).map_err(|_| CursorError)?;
        if BASE64URL_NOPAD.encode(&wire) != token || wire.len() < 32 {
            return Err(CursorError);
        }
        let (body, tag) = wire.split_at(wire.len() - 32);
        let mut valid = false;
        for key in &self.keys {
            let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| CursorError)?;
            mac.update(body);
            valid |= mac.verify_slice(tag).is_ok();
        }
        if !valid {
            return Err(CursorError);
        }
        let value: T = minicbor_serde::from_slice(body).map_err(|_| CursorError)?;
        if minicbor_serde::to_vec(&value).map_err(|_| CursorError)? != body {
            return Err(CursorError);
        }
        Ok(value)
    }
}

fn valid_scopes(scopes: &BTreeMap<String, Position>) -> bool {
    scopes.len() <= MAX_SCOPES
        && scopes.iter().all(|(scope, pos)| {
            Scope::new(scope).is_ok()
                && !pos.source.incarnation.is_empty()
                && if scope == "accounts-directory" {
                    pos.source.kind == "host"
                } else {
                    matches!(pos.source.kind.as_str(), "js" | "sql")
                }
        })
}
