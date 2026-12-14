//! Provider navigation, one-time redemption and signup.
use super::*;

#[derive(Debug, PartialEq, Eq)]
pub enum AuthCallbackError {
    ExpiredState,
    InvalidState,
    Cancelled,
    ProviderError,
    RateLimited,
    Unknown(String),
}
impl AuthCallbackError {
    pub fn parse(reason: &str) -> Self {
        match reason {
            "expired_state" => Self::ExpiredState,
            "invalid_state" => Self::InvalidState,
            "cancelled" => Self::Cancelled,
            "provider_error" => Self::ProviderError,
            "rate_limited" => Self::RateLimited,
            other => Self::Unknown(other.into()),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    Google,
    Apple,
    Github,
}
impl Provider {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Google => "google",
            Self::Apple => "apple",
            Self::Github => "github",
        }
    }
}

/// Navigate directly. Keep the page's destination in browser storage.
pub fn start_url(provider: Provider, device_key: &str, purpose: &str, bus_pub: Option<&str>) -> String {
    let mut url = format!(
        "/v1/auth/start?provider={}&device_key={}&purpose={}",
        provider.name(),
        encode(device_key),
        encode(purpose)
    );
    if let Some(bus) = bus_pub {
        url.push_str("&colony=");
        url.push_str(&encode(bus));
    }
    url.push_str("&return_path=/auth/done");
    url
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Action {
    NeedsFreshCheck { purpose: String },
    Deleted { colony: Option<String> },
    Unlinked { provider: Provider },
    Linked { provider: Provider },
    Approved,
    ExportApproved { export_id: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SignIn {
    NeedsHandle { signup_token: String, invite_token: Option<String> },
    NoColonies { person_id: PersonId, handle: String, accounts_jwt: String, expires_at: DateTime<Utc> },
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum Redeem {
    SignIn(SignIn),
    Action(Action),
    Credentials(ColonyCredentials),
}

/// For link and fresh purposes, also authorize with the existing device.
pub fn redeem(redeem_code: &str, proof: KeyProof<'_>) -> HttpRequest<Redeem> {
    post(
        "/v1/auth/redeem",
        json!({
            "redeem_code": redeem_code,
            "device_key": proof.public_key,
            "label": proof.label,
            "proof_signature": BASE64URL_NOPAD.encode(proof.signature)
        }),
    )
}

#[derive(Debug, Deserialize)]
pub struct Signup {
    pub person_id: PersonId,
    pub handle: String,
    pub personal: ColonyCredentials,
    pub joined_colony: Option<Membership>,
}

pub fn signup(signup_token: &str, handle: &str, proof: KeyProof<'_>) -> HttpRequest<Signup> {
    post(
        "/v1/auth/signup",
        json!({
            "signup_token": signup_token,
            "handle": handle,
            "device_key": proof.public_key,
            "label": proof.label,
            "proof_signature": BASE64URL_NOPAD.encode(proof.signature)
        }),
    )
}
