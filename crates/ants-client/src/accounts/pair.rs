//! Terminal pairing. Check the verification URL against the trusted origin before display.
use super::*;

#[derive(Debug, Deserialize)]
pub struct PairSession {
    pub pair_id: String,
    pub user_code: String,
    pub verification_url: String,
    pub expires_at: DateTime<Utc>,
    pub poll_interval_secs: u32,
}

#[derive(Debug, Deserialize)]
pub struct PairDetails {
    pub pair_id: String,
    pub fingerprint: String,
    pub label: String,
    pub requested_admin: bool,
    pub colony_hint: Option<String>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Poll {
    Pending,
    Expired,
    Denied,
    Approved { handle: String, credentials: ColonyCredentials },
}

pub fn pair(
    terminal_pub: &str,
    xkey: &str,
    label: &str,
    requested_admin: bool,
    colony_hint: Option<&str>,
    signature: &[u8],
) -> HttpRequest<PairSession> {
    post(
        "/v1/pair",
        json!({
            "terminal_pub": terminal_pub,
            "xkey": xkey,
            "label": label,
            "requested_admin": requested_admin,
            "colony_hint": colony_hint,
            "proof_signature": BASE64URL_NOPAD.encode(signature)
        }),
    )
}

pub fn lookup_pair(user_code: &str) -> HttpRequest<PairDetails> {
    let code = user_code.replace([' ', '-'], "").to_ascii_uppercase();
    request("GET", format!("/v1/pair/{}", encode(&code)), Value::Null)
}

pub fn approve_pair(id: &str, bus_pub: &str, admin: bool) -> HttpRequest<Action> {
    post(format!("/v1/pair/{}/approve", encode(id)), json!({"colony":bus_pub,"admin":admin}))
}

pub fn deny_pair(id: &str) -> HttpRequest<()> {
    post(format!("/v1/pair/{}/deny", encode(id)), json!({}))
}

pub fn poll_pair(id: &str, terminal_pub: &str, signature: &[u8]) -> HttpRequest<Poll> {
    post(
        format!("/v1/pair/{}/poll", encode(id)),
        json!({"terminal_pub":terminal_pub,"proof_signature":BASE64URL_NOPAD.encode(signature)}),
    )
}
