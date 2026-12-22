//! What binds a callback to the sign-in it answers: the signed `state` that carries the sign-in's id, provider, purpose
//! and expiry (and the colony's bus key when the sign-in is to enrol into one), and the PKCE verifier and challenge.

use anyhow::{Context as _, Result, anyhow, bail};
use data_encoding::BASE64URL_NOPAD;
use ring::{digest, hmac};
use serde::{Deserialize, Serialize};

use super::{Provider, random_token};

/// What a sign-in's `state` says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct State {
    /// Random, so that two sign-ins never share a state.
    pub id: String,
    pub provider: Provider,
    /// Opaque to OIDC. The accounts service interprets the exact signed value.
    pub purpose: String,
    /// The public key of the colony's bus account the sign-in enrols into, when it is for one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colony: Option<String>,
    /// Seconds since the epoch.
    pub expires_at: u64,
}

impl State {
    fn validate_purpose(purpose: &str) -> Result<()> {
        if purpose.is_empty() {
            bail!("a state with an empty purpose");
        }
        Ok(())
    }

    /// A sign-in of `provider` for `purpose`, valid for `ttl` seconds from `now`.
    pub(crate) fn new(provider: Provider, purpose: &str, colony: Option<String>, now: u64, ttl: u64) -> Result<Self> {
        Self::validate_purpose(purpose)?;
        Ok(Self {
            id: random_token(16)?,
            provider,
            purpose: purpose.to_owned(),
            colony,
            expires_at: now.saturating_add(ttl),
        })
    }
}

/// The key that signs states (HMAC-SHA256): the accounts service's own, never shared.
pub(crate) struct StateKey(hmac::Key);

impl StateKey {
    /// Shortest key accepted: the length of the hash.
    const MIN_LEN: usize = 32;

    pub(crate) fn from_bytes(key: &[u8]) -> Result<Self> {
        if key.len() < Self::MIN_LEN {
            bail!("a state key is at least {} bytes", Self::MIN_LEN);
        }
        Ok(Self(hmac::Key::new(hmac::HMAC_SHA256, key)))
    }

    /// `state` as the token the provider echoes: its JSON and the signature of that, in base64url.
    pub(crate) fn sign(&self, state: &State) -> Result<String> {
        let body = BASE64URL_NOPAD.encode(&serde_json::to_vec(state).context("encoding a state")?);
        let tag = hmac::sign(&self.0, body.as_bytes());
        Ok(format!("{body}.{}", BASE64URL_NOPAD.encode(tag.as_ref())))
    }

    /// The state `token` carries when this key signed it, it is of `provider` and `now` is before its expiry.
    pub(crate) fn verify(&self, token: &str, provider: Provider, now: u64) -> Result<State> {
        let (body, tag) = token.split_once('.').ok_or_else(|| anyhow!("a state that is not signed"))?;
        let tag = BASE64URL_NOPAD.decode(tag.as_bytes()).map_err(|_| anyhow!("a state with a malformed signature"))?;
        hmac::verify(&self.0, body.as_bytes(), &tag).map_err(|_| anyhow!("a state that this service did not sign"))?;
        let json = BASE64URL_NOPAD.decode(body.as_bytes()).map_err(|_| anyhow!("a state with a malformed body"))?;
        let state: State = serde_json::from_slice(&json).context("a state with a malformed body")?;
        State::validate_purpose(&state.purpose)?;
        if state.provider != provider {
            bail!("a state of {}, not of {}", state.provider.as_str(), provider.as_str());
        }
        if now >= state.expires_at {
            bail!("a state that expired");
        }
        Ok(state)
    }
}

/// A PKCE pair ([RFC 7636](https://www.rfc-editor.org/rfc/rfc7636)): the secret `verifier` that the token request
/// proves, and its S256 `challenge` that the authorization request carries.
pub(crate) struct Pkce {
    pub verifier: String,
    pub challenge: String,
}

impl Pkce {
    pub(crate) fn generate() -> Result<Self> {
        Ok(Self::from_verifier(random_token(32)?))
    }

    pub(crate) fn from_verifier(verifier: String) -> Self {
        let challenge = BASE64URL_NOPAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes()).as_ref());
        Self { verifier, challenge }
    }
}
