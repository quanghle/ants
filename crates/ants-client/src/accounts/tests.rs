//! Accounts HTTP contract and canonical proof vectors.
use super::*;

mod auth;
mod colonies;
mod error;
mod export;
mod pair;
mod person;
mod signing;

const ID: &str = "019610ab-5678-7000-8000-000000000000";
const TIME: &str = "2026-12-01T00:00:00Z";
const PROOF: KeyProof<'static> = KeyProof { public_key: "U", label: None, signature: &[251, 255] };
fn credentials() -> Value {
    json!({
        "colony": "A",
        "name": "amy",
        "kind": "personal",
        "role": "owner",
        "hub_url": "wss://hub",
        "user_jwt": "jwt",
        "expires_at": TIME
    })
}
fn check<T>(r: &HttpRequest<T>, method: &str, url: &str, body: Value) {
    assert_eq!(r.method, method);
    assert_eq!(r.url, url);
    if body.is_null() {
        assert!(r.body.is_empty());
    } else {
        assert_eq!(serde_json::from_slice::<Value>(&r.body).unwrap(), body);
    }
}
fn ok<T: serde::de::DeserializeOwned>(r: &HttpRequest<T>, body: Value) -> T {
    r.parse(200, body.to_string().as_bytes()).unwrap()
}
#[test]
fn reserved_routes() {
    assert!(RESERVED_NAMES.contains(&"pair"));
    assert!(is_reserved("pair"));
    assert!(validate_name("pair").is_err());
}
