//! Hosted accounts HTTP contract for browsers and terminal clients.
//!
//! Resolve each origin-relative URL against the trusted accounts origin. For a device request,
//! sign [HttpRequest::signing_bytes] using the JWT subject and attach the result with
//! [HttpRequest::authorize]. Send the body unchanged. Key proofs use the same timestamp
//! and nonce as the headers. Keep tokens, bodies and headers out of logs.
//! Colony arguments are immutable bus public keys, never display names.
pub use ants_proto::accounts::{
    ColonyCredentials, ColonyKind, ColonyRole, PersonId, reserved,
    reserved::{CLAIM_RESERVED_NAMES, RESERVED_NAMES, is_claim_reserved, is_reserved, validate_claim, validate_name},
};
use chrono::{DateTime, Utc};
use data_encoding::BASE64URL_NOPAD;
use serde::Deserialize;
use serde_json::{Value, json};
use std::marker::PhantomData;

mod auth;
mod colonies;
mod error;
mod export;
mod forwarding;
mod invites;
mod pair;
mod person;
mod signing;
pub use auth::*;
pub use colonies::*;
pub use error::*;
pub use export::*;
pub use forwarding::*;
pub use invites::*;
pub use pair::*;
pub use person::*;
pub use signing::*;

pub struct HttpRequest<T> {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
    response: PhantomData<T>,
}

impl<T: serde::de::DeserializeOwned> HttpRequest<T> {
    pub fn parse(&self, status: u16, body: &[u8]) -> Result<T, AccountsError> {
        parse(status, body)
    }
}
impl<T> HttpRequest<T> {
    pub fn signing_bytes(&self, timestamp: &str, nonce: &str) -> Vec<u8> {
        request_signing_bytes(self.method, &self.url, &self.body, timestamp, nonce)
    }
    /// Use an RFC3339 UTC timestamp, a fresh UUIDv4 and the raw Ed25519 signature.
    pub fn authorize(&mut self, jwt: &str, timestamp: &str, nonce: &str, signature: &[u8]) {
        self.headers.retain(|(key, _)| *key == "Content-Type");
        self.headers.extend([
            ("Authorization", format!("Ants-Device {jwt}")),
            ("X-Ants-Timestamp", timestamp.into()),
            ("X-Ants-Nonce", nonce.into()),
            ("X-Ants-Signature", BASE64URL_NOPAD.encode(signature)),
        ]);
    }
}

fn request<T>(method: &'static str, url: impl Into<String>, body: Value) -> HttpRequest<T> {
    let mut headers = vec![];
    let body = if body.is_null() {
        vec![]
    } else {
        headers.push(("Content-Type", "application/json".into()));
        body.to_string().into_bytes()
    };
    HttpRequest { method, url: url.into(), headers, body, response: PhantomData }
}

fn post<T>(url: impl Into<String>, mut body: Value) -> HttpRequest<T> {
    if let Some(fields) = body.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
    }
    request("POST", url, body)
}

fn encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_~.".contains(&byte) {
            out.push(char::from(byte));
        } else {
            use std::fmt::Write;
            write!(out, "%{byte:02X}").unwrap();
        }
    }
    out
}

fn colony(bus_pub: &str) -> String {
    format!("/v1/colonies/{}", encode(bus_pub))
}

/// Raw signature by the key being enrolled.
#[derive(Clone, Copy)]
pub struct KeyProof<'a> {
    pub public_key: &'a str,
    pub label: Option<&'a str>,
    pub signature: &'a [u8],
}
impl KeyProof<'_> {
    fn body(self) -> Value {
        json!({"public_key":self.public_key,"label":self.label,"proof_signature":BASE64URL_NOPAD.encode(self.signature)})
    }
}

#[cfg(test)]
mod tests;
