//! Sign-in through OpenID Connect's authorization code flow with PKCE, for Google and for Apple: the redirect that
//! starts it ([`Oidc::authorization_url`]) and the exchange of the callback's code for the ID token, which is verified
//! and read for the user's stable id ([`Oidc::identity`]).

use anyhow::{Context as _, Result, bail};
use hyper::http::Method;
use serde_json::Value;

use super::apple::AppleKey;
use super::jwt::{self, Expect, Jwks};
use super::state::Pkce;
use super::{Identity, Link, MAX_ANSWER, Provider, answer};
use crate::http::form_encode;

const GOOGLE_AUTHORIZE: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN: &str = "https://oauth2.googleapis.com/token";
const GOOGLE_KEYS: &str = "https://www.googleapis.com/oauth2/v3/certs";
const GOOGLE_ISSUERS: [&str; 2] = ["https://accounts.google.com", "accounts.google.com"];

const APPLE_AUTHORIZE: &str = "https://appleid.apple.com/auth/authorize";
const APPLE_TOKEN: &str = "https://appleid.apple.com/auth/token";
const APPLE_KEYS: &str = "https://appleid.apple.com/auth/keys";
pub(crate) const APPLE_ISSUER: &str = "https://appleid.apple.com";

/// How the client proves itself at the token endpoint.
pub(crate) enum ClientSecret {
    /// Google's: a secret kept in a file.
    Static(String),
    /// Apple's: a short-lived ES256 JWT signed with the `.p8` key, made for each exchange.
    Apple(Box<AppleKey>),
}

/// One OpenID Connect provider and the client registered with it.
pub(crate) struct Oidc {
    provider: Provider,
    client_id: String,
    secret: ClientSecret,
    redirect_uri: String,
    authorize_url: String,
    token_url: String,
    /// The issuers an ID token may name, the first the canonical one its links are keyed by: Google signs as either
    /// `https://accounts.google.com` or `accounts.google.com`, one issuer.
    issuers: Vec<String>,
    jwks: Jwks,
    scope: &'static str,
    form_post: bool,
}

impl Oidc {
    /// Google. `with_email` asks for the `email` scope, which a self-hosted colony needs for `email_domains` or
    /// Workspace `hd`; a hosted sign-up asks for `openid` only, so no email is even fetched.
    pub(crate) fn google(client_id: &str, secret: String, redirect_uri: &str, with_email: bool) -> Self {
        Self {
            provider: Provider::Google,
            client_id: client_id.to_owned(),
            secret: ClientSecret::Static(secret),
            redirect_uri: redirect_uri.to_owned(),
            authorize_url: GOOGLE_AUTHORIZE.to_owned(),
            token_url: GOOGLE_TOKEN.to_owned(),
            issuers: GOOGLE_ISSUERS.map(str::to_owned).to_vec(),
            jwks: Jwks::new(GOOGLE_KEYS),
            scope: if with_email { "openid email" } else { "openid" },
            form_post: false,
        }
    }

    /// Apple. `with_email` asks for the `email` scope, which Apple answers only by `form_post`; without it the
    /// answer is a `GET` of the query string.
    pub(crate) fn apple(key: AppleKey, redirect_uri: &str, with_email: bool) -> Self {
        Self {
            provider: Provider::Apple,
            client_id: key.client_id().to_owned(),
            secret: ClientSecret::Apple(Box::new(key)),
            redirect_uri: redirect_uri.to_owned(),
            authorize_url: APPLE_AUTHORIZE.to_owned(),
            token_url: APPLE_TOKEN.to_owned(),
            issuers: vec![APPLE_ISSUER.to_owned()],
            jwks: Jwks::new(APPLE_KEYS),
            scope: if with_email { "openid email" } else { "openid" },
            form_post: with_email,
        }
    }

    /// This provider at other endpoints: a stub in tests, or a provider of the same protocol.
    pub(crate) fn at(mut self, authorize_url: &str, token_url: &str, keys_url: &str, issuer: &str) -> Self {
        self.authorize_url = authorize_url.to_owned();
        self.token_url = token_url.to_owned();
        self.jwks = Jwks::new(keys_url);
        self.issuers = vec![issuer.to_owned()];
        self
    }

    /// The canonical issuer this provider's links are keyed by.
    pub(crate) fn issuer(&self) -> &str {
        &self.issuers[0]
    }

    pub(crate) fn provider(&self) -> Provider {
        self.provider
    }

    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Where to send the browser to sign in, for the signed `state` token, the `pkce` pair and the random `nonce`.
    pub(crate) fn authorization_url(&self, state: &str, pkce: &Pkce, nonce: &str) -> String {
        let mut query = vec![
            ("response_type", "code"),
            ("client_id", self.client_id.as_str()),
            ("redirect_uri", self.redirect_uri.as_str()),
            ("scope", self.scope),
            ("state", state),
            ("nonce", nonce),
            ("code_challenge", pkce.challenge.as_str()),
            ("code_challenge_method", "S256"),
        ];
        if self.form_post {
            query.push(("response_mode", "form_post"));
        }
        let sep = if self.authorize_url.contains('?') { '&' } else { '?' };
        format!("{}{sep}{}", self.authorize_url, form_encode(&query))
    }

    /// Who signed in, when the provider takes `code` with the `pkce_verifier` of the sign-in and answers an ID token
    /// for `nonce` that its keys signed. The code and the tokens end here.
    pub(crate) async fn identity(&self, code: &str, pkce_verifier: &str, nonce: &str, now: u64) -> Result<Identity> {
        let secret = match &self.secret {
            ClientSecret::Static(secret) => secret.clone(),
            ClientSecret::Apple(key) => key.client_secret(now)?,
        };
        let form = form_encode(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &self.redirect_uri),
            ("client_id", &self.client_id),
            ("client_secret", &secret),
            ("code_verifier", pkce_verifier),
        ]);
        let (status, body) = super::fetch(
            Method::POST,
            &self.token_url,
            &[("accept", "application/json".to_owned())],
            Some(("application/x-www-form-urlencoded", form.into_bytes())),
            MAX_ANSWER,
        )
        .await
        .with_context(|| format!("exchanging the {} code", self.provider.as_str()))?;
        let token = answer(status, &body, "exchanging the code")?;
        let id_token = token.get("id_token").and_then(Value::as_str).context("the provider answered no ID token")?;
        let issuers: Vec<&str> = self.issuers.iter().map(String::as_str).collect();
        let expect =
            Expect { issuers: &issuers, audience: &self.client_id, nonce: Some(nonce), require_exp: true, now };
        let claims = jwt::verify(&self.jwks, id_token, &expect).await?;
        self.read(&claims)
    }

    fn read(&self, claims: &Value) -> Result<Identity> {
        let text = |name: &str| claims.get(name).and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_owned);
        let Some(sub) = text("sub") else {
            bail!("an ID token with no subject");
        };
        // Apple writes `email_verified` as the string "true".
        let verified = match claims.get("email_verified") {
            Some(Value::Bool(verified)) => *verified,
            Some(Value::String(verified)) => verified == "true",
            _ => false,
        };
        let asked_email = self.scope.contains("email");
        Ok(Identity {
            provider: self.provider,
            link: Link::Oidc { issuer: self.issuer().to_owned(), subject: sub },
            hint: None,
            email: text("email").filter(|_| asked_email && verified),
            hosted_domain: text("hd").filter(|_| self.provider == Provider::Google && asked_email && verified),
        })
    }
}
