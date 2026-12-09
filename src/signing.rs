//! The member SSH key registry and its OpenSSH trust files.

use std::{io::Write, path::Path, process::Stdio};

use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode,
};
use chrono::DateTime;
use data_encoding::BASE64;
use serde::Deserialize;
use tempfile::NamedTempFile;
use tokio::process::Command;

use crate::{
    api::{KeyChange, NewKey, SigningKey, now_ms},
    auth::{Member, SERVER_PRINCIPAL},
    server::{App, Fail, Reply, new_id, refuse},
};

pub const MAX_KEY_BYTES: usize = 16 * 1024;
const ALLOWED: &str = "allowed_signers";
const REVOKED: &str = "revoked_signers";

pub fn plain_principal(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// Strip the optional comment before sending or storing any part of the file.
pub fn public_key(text: &str) -> Result<String> {
    ensure!(text.len() <= MAX_KEY_BYTES, "public key exceeds 16 KiB");
    let text = text.trim();
    ensure!(!text.contains(['\r', '\n']), "expected one OpenSSH public key");
    let mut words = text.split_ascii_whitespace();
    let kind = words.next().context("expected an OpenSSH public key")?;
    let blob = words.next().context("expected an OpenSSH public key")?;
    ensure!(
        (kind.starts_with("ssh-") || kind.starts_with("ecdsa-") || kind.starts_with("sk-"))
            && !kind.contains("-cert-")
            && kind.bytes().all(|b| b.is_ascii_alphanumeric() || b".@_-".contains(&b)),
        "expected an OpenSSH public key, not a certificate or private key"
    );
    let bytes = BASE64.decode(blob.as_bytes()).context("invalid public key encoding")?;
    let len = bytes.get(..4).and_then(|n| n.try_into().ok()).map(u32::from_be_bytes);
    ensure!(
        len.is_some_and(|len| len as usize == kind.len()) && bytes[4..].starts_with(kind.as_bytes()),
        "public key type does not match its encoding"
    );
    Ok(format!("{kind} {blob}"))
}

async fn fingerprint(key: &str) -> Reply<String> {
    let mut file = NamedTempFile::new().context("creating a temporary public key file")?;
    writeln!(file, "{key}").context("writing a temporary public key file")?;
    let output = Command::new("ssh-keygen")
        .args(["-E", "sha256", "-lf"])
        .arg(file.path())
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .context("running ssh-keygen to validate a public key")?;
    if !output.status.success() {
        return refuse(StatusCode::BAD_REQUEST, "not a valid OpenSSH public key");
    }
    let output = String::from_utf8(output.stdout).context("reading ssh-keygen output")?;
    Ok(output
        .split_ascii_whitespace()
        .nth(1)
        .filter(|field| field.starts_with("SHA256:"))
        .context("ssh-keygen did not print a SHA256 fingerprint")?
        .to_owned())
}

async fn all(app: &App, member: &str) -> Result<Vec<SigningKey>> {
    Ok(sqlx::query_as("SELECT * FROM signing_keys WHERE $1 = '' OR member = $1 ORDER BY id")
        .bind(member)
        .fetch_all(&app.db)
        .await?)
}

fn utc(ms: i64) -> Result<String> {
    let time = DateTime::from_timestamp_millis(ms).context("invalid signing key timestamp")?;
    Ok(time.format("%Y%m%d%H%M%SZ").to_string())
}

struct TrustFiles {
    allowed: NamedTempFile,
    revoked: NamedTempFile,
}

impl TrustFiles {
    fn prepare<'a>(data: &Path, keys: impl IntoIterator<Item = &'a SigningKey>) -> Result<Self> {
        let mut allowed = NamedTempFile::new_in(data).context("preparing allowed signers")?;
        let mut revoked = NamedTempFile::new_in(data).context("preparing revoked signers")?;
        for key in keys {
            if key.revoked != 0 {
                writeln!(revoked, "{}", key.key).context("writing revoked signers")?;
                continue;
            }
            // OpenSSH requires distinct endpoints; Git's committer times have only second precision.
            if key.removed_at != 0 && key.removed_at / 1000 <= key.added_at / 1000 {
                continue;
            }
            ensure!(key.member != SERVER_PRINCIPAL && plain_principal(&key.member), "invalid signing key principal");
            let after = utc(key.added_at)?;
            let before =
                if key.removed_at == 0 { String::new() } else { format!(",valid-before=\"{}\"", utc(key.removed_at)?) };
            writeln!(allowed, "{} namespaces=\"git\",valid-after=\"{after}\"{before} {}", key.member, key.key)
                .context("writing allowed signers")?;
        }
        Ok(Self { allowed, revoked })
    }

    fn publish(self, data: &Path) -> Result<()> {
        publish(self.revoked, data, REVOKED)?;
        publish(self.allowed, data, ALLOWED)
    }
}

fn publish(file: NamedTempFile, data: &Path, name: &str) -> Result<()> {
    file.persist(data.join(name)).with_context(|| format!("replacing {name}"))?;
    Ok(())
}

pub async fn write_files(app: &App) -> Result<()> {
    let keys = all(app, "").await?;
    TrustFiles::prepare(&app.config.data, &keys)?.publish(&app.config.data)
}

#[derive(Deserialize)]
pub struct KeyFilter {
    member: Option<String>,
}

pub async fn list(State(app): State<App>, _: Member, Query(filter): Query<KeyFilter>) -> Reply<Json<Vec<SigningKey>>> {
    Ok(Json(all(&app, filter.member.as_deref().unwrap_or_default()).await?))
}

pub async fn add(State(app): State<App>, by: Member, Json(new): Json<NewKey>) -> Reply<Json<SigningKey>> {
    if !plain_principal(&by.name) {
        return refuse(StatusCode::FORBIDDEN, "member name is not an SSH principal");
    }
    let key = public_key(&new.key).map_err(|e| Fail(StatusCode::BAD_REQUEST, e.to_string()))?;
    let fingerprint = {
        let _slot = app
            .key_checks
            .try_acquire()
            .map_err(|_| Fail(StatusCode::SERVICE_UNAVAILABLE, "too many public key checks; retry later".into()))?;
        fingerprint(&key).await?
    };
    let _merging = app.merging.lock().await;
    let data = &app.config.data;
    let mut keys = all(&app, "").await?;
    if let Some(index) = keys.iter().position(|known| known.fingerprint == fingerprint) {
        let known = &keys[index];
        if known.member != by.name {
            return refuse(StatusCode::CONFLICT, format!("{fingerprint} is registered to {}", known.member));
        }
        if known.removed_at != 0 {
            return refuse(StatusCode::CONFLICT, format!("{fingerprint} is retired; use a new key"));
        }
        TrustFiles::prepare(data, &keys)?.publish(data)?;
        return Ok(Json(keys.swap_remove(index)));
    }

    let key = SigningKey {
        id: new_id(),
        member: by.name,
        format: "ssh".into(),
        key,
        fingerprint,
        added_at: now_ms(),
        removed_at: 0,
        revoked: 0,
    };
    let files = TrustFiles::prepare(data, keys.iter().chain(std::iter::once(&key)))?;
    // Publish additions only after they are committed; a failed publish can be retried with the same key.
    sqlx::query(
        "INSERT INTO signing_keys (id, member, format, key, fingerprint, added_at, removed_at, revoked) \
         VALUES ($1, $2, $3, $4, $5, $6, 0, 0)",
    )
    .bind(&key.id)
    .bind(&key.member)
    .bind(&key.format)
    .bind(&key.key)
    .bind(&key.fingerprint)
    .bind(key.added_at)
    .execute(&app.db)
    .await?;
    files.publish(data)?;
    Ok(Json(key))
}

pub async fn remove(State(app): State<App>, by: Member, Json(change): Json<KeyChange>) -> Reply<Json<SigningKey>> {
    retire(&app, by, &change.fingerprint, false).await.map(Json)
}

pub async fn revoke(State(app): State<App>, by: Member, Json(change): Json<KeyChange>) -> Reply<Json<SigningKey>> {
    retire(&app, by, &change.fingerprint, true).await.map(Json)
}

async fn retire(app: &App, by: Member, fingerprint: &str, revoke: bool) -> Reply<SigningKey> {
    let _merging = app.merging.lock().await;
    let data = &app.config.data;
    let mut keys = all(app, "").await?;
    let Some(index) = keys.iter().position(|key| key.fingerprint == fingerprint) else {
        return refuse(StatusCode::NOT_FOUND, format!("no key {fingerprint}"));
    };
    let key = &mut keys[index];
    if key.member != by.name && !by.admin {
        return refuse(StatusCode::FORBIDDEN, format!("only {} and admins can remove or revoke this key", key.member));
    }
    let changed = key.removed_at == 0 || (revoke && key.revoked == 0);
    if key.removed_at == 0 {
        key.removed_at = now_ms();
    }
    if revoke {
        key.revoked = 1;
    }
    let TrustFiles { allowed, revoked } = TrustFiles::prepare(data, &keys)?;
    let (first, second) =
        if revoke { ((revoked, REVOKED), (allowed, ALLOWED)) } else { ((allowed, ALLOWED), (revoked, REVOKED)) };
    // Narrow trust before committing. On revocation, the deny list takes effect even if the allow list stays stale.
    publish(first.0, data, first.1)?;
    let key = keys.swap_remove(index);
    if changed {
        sqlx::query("UPDATE signing_keys SET removed_at = $1, revoked = $2 WHERE id = $3")
            .bind(key.removed_at)
            .bind(key.revoked)
            .bind(&key.id)
            .execute(&app.db)
            .await?;
    }
    publish(second.0, data, second.1)?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_in_the_registration_second_does_not_widen_trust() {
        let data = tempfile::tempdir().unwrap();
        let key = SigningKey {
            id: new_id(),
            member: "dev-a".into(),
            format: "ssh".into(),
            key: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl".into(),
            fingerprint: "SHA256:+DiY3wvvV6TuJJhbpZisF/zLDA0zPMSvHdkr4UvCOqU".into(),
            added_at: 1_796_785_376_100,
            removed_at: 1_796_785_376_900,
            revoked: 0,
        };
        TrustFiles::prepare(data.path(), [&key]).unwrap().publish(data.path()).unwrap();
        assert_eq!(std::fs::read(data.path().join(ALLOWED)).unwrap(), b"");
        assert_eq!(std::fs::read(data.path().join(REVOKED)).unwrap(), b"");
    }
}
