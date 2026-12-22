//! What is Apple's alone: the client secret, an ES256 JWT signed with the Sign in with Apple `.p8` key, and the
//! server-to-server notifications ([Apple's docs](https://developer.apple.com/documentation/sign_in_with_apple/processing_changes_for_sign_in_with_apple_accounts))
//! about a person's account: its deletion and the person's revoking this app's consent.

use anyhow::{Context as _, Result, anyhow, bail};
use data_encoding::{BASE64, BASE64URL_NOPAD};
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use serde::Deserialize;
use serde_json::{Value, json};

use super::Link;
use super::jwt::{self, Expect, Jwks};
use super::openid::APPLE_ISSUER;

/// Longest life of a client secret: Apple takes up to six months, and a service that signs one per exchange needs
/// minutes.
const SECRET_TTL: u64 = 5 * 60;

/// The Sign in with Apple key of the service, and the identifiers that go with it.
pub(crate) struct AppleKey {
    team_id: String,
    key_id: String,
    client_id: String,
    pair: EcdsaKeyPair,
}

impl AppleKey {
    /// From the `.p8` file's PEM (PKCS#8, ECDSA P-256), the team id, the key id and the Services ID (`client_id`).
    pub(crate) fn from_pem(team_id: &str, key_id: &str, client_id: &str, pem: &str) -> Result<Self> {
        if [team_id, key_id, client_id].iter().any(|id| id.trim().is_empty()) {
            bail!("missing Apple team, key or client ID");
        }
        let base64: String = pem.lines().map(str::trim).filter(|line| !line.starts_with("-----")).collect();
        let der = BASE64.decode(base64.as_bytes()).context("the Apple key is not a PEM file")?;
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &der, &SystemRandom::new())
            .map_err(|_| anyhow!("the Apple key is not an ECDSA P-256 private key in PKCS#8"))?;
        Ok(Self { team_id: team_id.to_owned(), key_id: key_id.to_owned(), client_id: client_id.to_owned(), pair })
    }

    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// The client secret for the token endpoint, valid for five minutes from `now`.
    pub(crate) fn client_secret(&self, now: u64) -> Result<String> {
        let header = json!({"alg": "ES256", "kid": self.key_id, "typ": "JWT"});
        let claims = json!({
            "iss": self.team_id, "sub": self.client_id, "aud": APPLE_ISSUER,
            "iat": now, "exp": now + SECRET_TTL,
        });
        let part = |value: &Value| BASE64URL_NOPAD.encode(value.to_string().as_bytes());
        let signed = format!("{}.{}", part(&header), part(&claims));
        let signature = self.pair.sign(&SystemRandom::new(), signed.as_bytes()).map_err(|_| anyhow!("signing"))?;
        Ok(format!("{signed}.{}", BASE64URL_NOPAD.encode(signature.as_ref())))
    }
}

/// What a notification says happened to the person's account, by its Apple link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Event {
    /// `account-delete`: the person deleted the Apple account: the person is deleted here too.
    AccountDelete,
    /// `consent-revoked`: the person stopped using Sign in with Apple for this app: the link is unlinked, or revoked
    /// when it is the person's only one.
    ConsentRevoked,
    /// `email-enabled`, `email-disabled` and what Apple adds: nothing to do, as no email is kept.
    Other(String),
}

/// A verified notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Notification {
    /// The notification's `jti`, which makes a retry recognisable.
    pub id: Option<String>,
    /// Apple's `sub` within Apple's issuer.
    pub link: Link,
    pub event: Event,
}

#[derive(Deserialize)]
struct Body {
    payload: String,
}

/// The notification in `body`, the JSON `{"payload": "<jwt>"}` that Apple posts to the notification URL, when `jwks`
/// (Apple's keys) signed its JWT for `client_id`. Apple's JWT has no `exp`, so a notification stays valid; it is
/// idempotent to act on again.
pub(crate) async fn verify_notification(jwks: &Jwks, client_id: &str, body: &[u8], now: u64) -> Result<Notification> {
    let body: Body = serde_json::from_slice(body).context("a notification that is not {\"payload\": …}")?;
    let expect = Expect { issuers: &[APPLE_ISSUER], audience: client_id, nonce: None, require_exp: false, now };
    let claims = jwt::verify(jwks, &body.payload, &expect).await?;
    parse(&claims)
}

fn parse(claims: &Value) -> Result<Notification> {
    // `events` is a JSON object written as a string.
    let events = match claims.get("events") {
        Some(Value::String(events)) => serde_json::from_str(events).context("a notification with malformed events")?,
        Some(events @ Value::Object(_)) => events.clone(),
        _ => bail!("a notification with no events"),
    };
    let text = |name: &str| events.get(name).and_then(Value::as_str).filter(|s| !s.is_empty());
    let subject = text("sub").context("a notification with no subject")?.to_owned();
    let event = match text("type").context("a notification with no type")? {
        "account-delete" => Event::AccountDelete,
        "consent-revoked" => Event::ConsentRevoked,
        other => Event::Other(other.chars().take(64).collect()),
    };
    let id = claims.get("jti").and_then(Value::as_str).map(str::to_owned);
    Ok(Notification { id, link: Link::Oidc { issuer: APPLE_ISSUER.to_owned(), subject }, event })
}
