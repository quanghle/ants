//! The identity check of the accounts service and of a self-hosted signer: Google and Apple through OpenID Connect
//! ([`openid`], [`apple`]) and GitHub through OAuth ([`github`]), each by the authorization code flow with PKCE and a
//! signed [`state`]. A check yields the provider's stable id for the user and nothing else that is kept: the
//! authorization code, the access token and the ID token live in the one call that exchanges them and are dropped
//! with it. ID tokens and Apple's server-to-server notifications are verified against the provider's keys ([`jwt`]).
//! Nothing here keeps a database, serves a route or reads a config file: the accounts service and the signer wire it.

#![cfg_attr(
    not(test),
    expect(dead_code, reason = "the accounts service and the signer's multi-provider registration take it up")
)]

pub(crate) mod apple;
pub(crate) mod github;
pub(crate) mod jwt;
pub(crate) mod openid;
pub(crate) mod state;

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, Result, anyhow, bail};
use data_encoding::BASE64URL_NOPAD;
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::{Deserialize, Serialize};

use crate::http::form_decode;

/// Longest answer read from a provider.
const MAX_ANSWER: usize = 256 * 1024;

async fn fetch(
    method: hyper::Method,
    url: &str,
    headers: &[(&str, String)],
    body: Option<(&str, Vec<u8>)>,
    limit: usize,
) -> Result<(hyper::StatusCode, hyper::body::Bytes)> {
    tokio::time::timeout(std::time::Duration::from_secs(15), crate::http::fetch(method, url, headers, body, limit))
        .await
        .context("provider request timed out")?
}

/// A provider a person signs in with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Provider {
    Google,
    Apple,
    Github,
}

impl Provider {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Google => "google",
            Self::Apple => "apple",
            Self::Github => "github",
        }
    }

    pub(crate) fn parse(name: &str) -> Result<Self> {
        match name {
            "google" => Ok(Self::Google),
            "apple" => Ok(Self::Apple),
            "github" => Ok(Self::Github),
            other => bail!("{other:?} is not a provider: google, apple or github"),
        }
    }
}

/// What a provider link is keyed by: the stable id a provider gives the user, never an email address, which changes
/// hands. An OIDC subject is unique only within its issuer, so the same `sub` from two issuers is two links.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Link {
    /// An OpenID Connect `sub` within the `issuer` that signed the ID token, in its canonical form.
    Oidc { issuer: String, subject: String },
    /// A GitHub OAuth numeric user id, as GitHub has no ID token and no issuer.
    Github { id: String },
}

/// The issuer column of a GitHub OAuth link: an OIDC issuer is an `https` URL, so this never collides with one.
pub(crate) const GITHUB_ISSUER: &str = "github";

impl Link {
    /// The `(issuer, subject)` the accounts store keys the link by.
    pub(crate) fn key(&self) -> (&str, &str) {
        match self {
            Self::Oidc { issuer, subject } => (issuer, subject),
            Self::Github { id } => (GITHUB_ISSUER, id),
        }
    }
}

/// Who a provider says signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    /// The configured provider that checked: its callback route and state binding, not the link's key.
    pub provider: Provider,
    pub link: Link,
    /// Only for a log line or an approval prompt, never for matching: GitHub's login.
    pub hint: Option<String>,
    /// A verified email address, only where the check asked for it (Google and Apple with `email` scope).
    pub email: Option<String>,
    /// Google Workspace's `hd`, only where the check asked for the `email` scope.
    pub hosted_domain: Option<String>,
}

/// What the provider's redirect to the callback carried: the authorization `code` and the signed `state` it echoes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Callback {
    pub code: String,
    pub state: String,
}

impl Callback {
    /// The callback of the query string of a `GET` or the form body of Apple's `form_post` `POST`, `params`. A
    /// refusal at the provider fails with the provider's error code, which says nothing secret.
    pub(crate) fn parse(params: &str) -> Result<Self> {
        let (mut code, mut state, mut error) = (None, None, None);
        for (key, value) in form_decode(params) {
            match key.as_str() {
                "code" => code = Some(value),
                "state" => state = Some(value),
                "error" => error = Some(value),
                _ => {}
            }
        }
        if let Some(error) = error {
            let error: String = error.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').take(64).collect();
            bail!("the provider refused the sign-in: {error}");
        }
        match (code, state) {
            (Some(code), Some(state)) if !code.is_empty() && !state.is_empty() => Ok(Self { code, state }),
            _ => bail!("the callback has no code or no state"),
        }
    }
}

/// Seconds since the epoch.
pub(crate) fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// `bytes` random bytes, base64url without padding.
pub(crate) fn random_token(bytes: usize) -> Result<String> {
    let mut buf = vec![0u8; bytes];
    SystemRandom::new().fill(&mut buf).map_err(|_| anyhow!("no random bytes"))?;
    Ok(BASE64URL_NOPAD.encode(&buf))
}

/// A JSON object of an HTTP answer, its status being a success; else the provider's `error` code, if any, as the
/// failure.
fn answer(status: hyper::http::StatusCode, body: &[u8], what: &str) -> Result<serde_json::Value> {
    let json: Option<serde_json::Value> = serde_json::from_slice(body).ok();
    let error = json.as_ref().and_then(|j| j.get("error")).and_then(|e| e.as_str());
    if let Some(error) = error {
        let error: String = error.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').take(64).collect();
        bail!("{what}: the provider answered {status}: {error}");
    }
    if !status.is_success() {
        bail!("{what}: the provider answered {status}");
    }
    json.with_context(|| format!("{what}: the provider's answer is not JSON"))
}

#[cfg(test)]
mod tests;
