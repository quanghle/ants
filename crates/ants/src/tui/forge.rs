//! The independent chat's signed-in, read-only forge transport.

use ants_client::api::{Api, HttpRequest};
use ants_tui::forge::{Found, PullDetails, PullRef, QueueEntry, RepoRef};
use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;

use crate::http::HttpApi;
use crate::remote::Device;

pub(super) async fn pull(origin: &str, device: &Device, text: &str) -> Result<ants_tui::exec::Done> {
    let pull = PullRef::parse(text, origin)?;
    let found = read::<PullDetails>(origin, device, &pull.repo, &format!("/pulls/{}", pull.number)).await?;
    let account = ants_tui::forge::text::clean(&found.account);
    Ok(ants_tui::exec::Done {
        line: format!("{account}/{}#{}: the pager shows it", found.repo, found.value.number),
        page: Some(ants_tui::forge::text::pull(&found)),
        ..Default::default()
    })
}

pub(super) async fn queue(origin: &str, device: &Device, text: &str) -> Result<ants_tui::exec::Done> {
    let repo = RepoRef::parse(text)?;
    let found = read::<Vec<QueueEntry>>(origin, device, &repo, "/queue").await?;
    let account = ants_tui::forge::text::clean(&found.account);
    let line = match found.value.len() {
        0 => format!("the merge queue of {account}/{} is empty", found.repo),
        n => format!("{n} in the merge queue of {account}/{}: the pager lists them", found.repo),
    };
    let page = (!found.value.is_empty()).then(|| ants_tui::forge::text::queue(&found));
    Ok(ants_tui::exec::Done { line, page, ..Default::default() })
}

async fn read<T: DeserializeOwned>(origin: &str, device: &Device, repo: &RepoRef, tail: &str) -> Result<Found<T>> {
    let loopback = ["http://127.0.0.1", "http://localhost", "http://[::1]"]
        .iter()
        .any(|local| origin.strip_prefix(local).is_some_and(|rest| rest.is_empty() || rest.starts_with(':')));
    anyhow::ensure!(
        origin.starts_with("https://") || loopback,
        "the forge {origin} is not https, which the sign-in with the credentials needs"
    );
    let api = HttpApi::new(origin)?;
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
    let signature = device.key.sign(format!("anthub-sign-in\n{origin}\n{at}").as_bytes())?;
    let body = serde_json::to_vec(&serde_json::json!({
        "jwt": device.jwt, "at": at, "signature": data_encoding::BASE64URL_NOPAD.encode(&signature),
    }))?;
    let session = call::<Session>(&api, "POST", "/api/session", None, body).await?;
    let account = repo.account.clone().unwrap_or_else(|| session.account.clone());
    anyhow::ensure!(!account.is_empty(), "the forge named no account for {}: ask as ACCOUNT/{}", repo.name, repo.name);
    let value =
        call(&api, "GET", &format!("/api/repos/{account}/{}{tail}", repo.name), Some(&session.token), Vec::new())
            .await?;
    Ok(Found { account, repo: repo.name.clone(), value })
}

#[derive(serde::Deserialize)]
struct Session {
    #[serde(default)]
    account: String,
    token: String,
}

async fn call<T: DeserializeOwned>(
    api: &HttpApi,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Vec<u8>,
) -> Result<T> {
    let mut request = HttpRequest::new(method, path, body).header("anthub-version", "0.5.0");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let answer = api.call(request).await.with_context(|| format!("asking the forge {}", api.url()))?;
    if answer.status >= 400 {
        let detail = serde_json::from_slice::<serde_json::Value>(&answer.body)
            .ok()
            .and_then(|value| value["error"].as_str().map(ants_tui::forge::text::clean));
        bail!("the forge {} refused: {}", api.url(), detail.unwrap_or_else(|| format!("HTTP {}", answer.status)));
    }
    anyhow::ensure!(answer.body.len() <= 8 << 20, "the forge {} answered too much", api.url());
    serde_json::from_slice(&answer.body).with_context(|| format!("invalid answer of the forge {}", api.url()))
}
