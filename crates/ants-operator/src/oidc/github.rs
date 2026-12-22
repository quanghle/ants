//! Sign-in through GitHub's OAuth authorization code flow with PKCE, github.com's or a GitHub Enterprise Server's.
//! GitHub signs no ID token: the one-shot access token reads `GET /user`, whose numeric `id` is the user's stable id.
//! The hosted service asks for no scope, so the token reaches the public profile only.

use anyhow::{Context as _, Result, bail};
use hyper::http::Method;
use serde_json::Value;

use super::state::Pkce;
use super::{Identity, Link, MAX_ANSWER, Provider, answer};
use crate::http::form_encode;

const GITHUB_URL: &str = "https://github.com";
const GITHUB_API_URL: &str = "https://api.github.com";

/// A GitHub OAuth App.
pub(crate) struct Github {
    client_id: String,
    secret: String,
    redirect_uri: String,
    github_url: String,
    api_url: String,
}

impl Github {
    /// github.com.
    pub(crate) fn new(client_id: &str, secret: String, redirect_uri: &str) -> Self {
        Self::at(client_id, secret, redirect_uri, GITHUB_URL, GITHUB_API_URL)
    }

    /// A GitHub at `github_url`, its API at `api_url`.
    pub(crate) fn at(client_id: &str, secret: String, redirect_uri: &str, github_url: &str, api_url: &str) -> Self {
        Self {
            client_id: client_id.to_owned(),
            secret,
            redirect_uri: redirect_uri.to_owned(),
            github_url: github_url.trim_end_matches('/').to_owned(),
            api_url: api_url.trim_end_matches('/').to_owned(),
        }
    }

    /// Where to send the browser to sign in, for the signed `state` token and the `pkce` pair.
    pub(crate) fn authorization_url(&self, state: &str, pkce: &Pkce) -> String {
        let query = form_encode(&[
            ("client_id", &self.client_id),
            ("redirect_uri", &self.redirect_uri),
            ("scope", ""),
            ("state", state),
            ("code_challenge", &pkce.challenge),
            ("code_challenge_method", "S256"),
        ]);
        format!("{}/login/oauth/authorize?{query}", self.github_url)
    }

    /// Who signed in, when GitHub takes `code` with the `pkce_verifier` of the sign-in. The code and the access token
    /// end here.
    pub(crate) async fn identity(&self, code: &str, pkce_verifier: &str) -> Result<Identity> {
        let form = form_encode(&[
            ("client_id", &self.client_id),
            ("client_secret", &self.secret),
            ("code", code),
            ("redirect_uri", &self.redirect_uri),
            ("code_verifier", pkce_verifier),
        ]);
        let url = format!("{}/login/oauth/access_token", self.github_url);
        let (status, body) = super::fetch(
            Method::POST,
            &url,
            &[("accept", "application/json".to_owned())],
            Some(("application/x-www-form-urlencoded", form.into_bytes())),
            MAX_ANSWER,
        )
        .await
        .context("exchanging the GitHub code")?;
        // GitHub reports a refused code as a 200 with an `error`.
        let token = answer(status, &body, "exchanging the code")?;
        let token = token
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .context("GitHub answered no access token")?;
        let headers = [
            ("accept", "application/vnd.github+json".to_owned()),
            ("x-github-api-version", "2022-11-28".to_owned()),
            ("authorization", format!("Bearer {token}")),
        ];
        let (status, body) = super::fetch(Method::GET, &format!("{}/user", self.api_url), &headers, None, MAX_ANSWER)
            .await
            .context("asking GitHub who signed in")?;
        if !status.is_success() {
            bail!("GitHub answered {status} to asking who signed in");
        }
        let user: Value = serde_json::from_slice(&body).context("GitHub's answer to asking who signed in")?;
        let id = user.get("id").and_then(Value::as_u64).filter(|id| *id > 0).context("GitHub's user has no id")?;
        let hint = user.get("login").and_then(Value::as_str).map(str::to_owned);
        let link = Link::Github { id: id.to_string() };
        Ok(Identity { provider: Provider::Github, link, hint, email: None, hosted_domain: None })
    }
}
