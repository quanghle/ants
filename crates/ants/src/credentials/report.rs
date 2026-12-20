//! Report revocations to ants-server after recording them on the bus.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ants_proto::DeviceRevocation;
use anyhow::{Context, Result, bail};
use hyper::Method;

use crate::{auth, http};

pub(crate) async fn to_service(dir: &Path) -> Result<()> {
    let Ok(url) = std::env::var("ANTS_SERVER") else { return Ok(()) };
    if url.is_empty() {
        return Ok(());
    }
    to_service_at(dir, &url).await
}

async fn to_service_at(dir: &Path, url: &str) -> Result<()> {
    let revocations = super::revoke::revoked(dir)?;
    if revocations.is_empty() {
        return Ok(());
    }
    let account = auth::account_key(dir)?;
    let key = reporter_key(dir)?;
    let jwt = auth::server_report_jwt(dir, &key)?;
    let path = format!("/v1/colonies/{account}/revocations");
    let endpoint = format!("{}{path}", url.trim_end_matches('/'));
    for revocation in revocations {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let timestamp = chrono::DateTime::from_timestamp(i64::try_from(now)?, 0)
            .context("timestamp")?
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let nonce = uuid::Uuid::new_v4().to_string();
        let body = serde_json::to_vec(&DeviceRevocation {
            key: revocation.key.clone(),
            revoked_at: revocation.revoked_at,
            name: None,
            device: None,
            role: None,
            epoch: None,
        })?;
        let signature = data_encoding::BASE64URL_NOPAD
            .encode(&key.sign(&ants_proto::api::signing_bytes("POST", &path, &body, &timestamp, &nonce))?);
        let id = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            format!("{}:{}", revocation.key, revocation.revoked_at).as_bytes(),
        );
        let headers = [
            ("Authorization", format!("Ants-Device {jwt}")),
            ("X-Ants-Timestamp", timestamp),
            ("X-Ants-Nonce", nonce),
            ("X-Ants-Signature", signature),
            ("Idempotency-Key", id.to_string()),
        ];
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            http::fetch(Method::POST, &endpoint, &headers, Some(("application/json", body)), 64 * 1024),
        )
        .await
        .context("ants-server revocation request timed out")??;
        if !response.0.is_success() {
            bail!("ants-server revocations answered {}: {}", response.0, String::from_utf8_lossy(&response.1));
        }
        let value: DeviceRevocation = serde_json::from_slice(&response.1).context("ants-server revocation answer")?;
        if value.epoch.is_none() {
            bail!("ants-server revocation answer omitted its epoch");
        }
    }
    Ok(())
}

fn reporter_key(dir: &Path) -> Result<nkeys::KeyPair> {
    let path = dir.join("server-reporter.nk");
    if path.try_exists()? {
        return auth::read_seed(&path);
    }
    let key = nkeys::KeyPair::new_user();
    let temp = dir.join(format!("server-reporter.{}.tmp", uuid::Uuid::new_v4()));
    auth::write_seed(&temp, &key)?;
    let linked = std::fs::hard_link(&temp, &path);
    std::fs::remove_file(&temp).with_context(|| format!("removing {}", temp.display()))?;
    match linked {
        Ok(()) => Ok(key),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => auth::read_seed(&path),
        Err(error) => Err(error).with_context(|| format!("creating {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reporter_uses_a_uuid_and_accepts_the_post_epoch() {
        let dir = ants_test_support::scratch_dir("revocation-reporter");
        let auth_dir = dir.join("auth");
        auth::init(&auth_dir).unwrap();
        let account = auth::account_key(&auth_dir).unwrap();
        let key = nkeys::KeyPair::new_user();
        super::super::revoke::revoke(&auth_dir, None, &[key.public_key()]).unwrap();
        let config = ants_server::Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\nstate_dir = \"{}\"",
            dir.join("state").display()
        ))
        .unwrap();
        let service = ants_server::Service::new(config).unwrap();
        let listener = service.bind().await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let accepting = service.clone();
        let task = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
        to_service_at(&auth_dir, &url).await.unwrap();
        to_service_at(&auth_dir, &url).await.unwrap();
        assert_eq!(service.colony(&account).unwrap().epoch(), 1);
        task.abort();
        let _ = task.await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}
