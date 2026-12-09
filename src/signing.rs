//! The server's SSH signing key, the member key registry and OpenSSH trust files.

use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    io::{ErrorKind, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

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
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    time::timeout,
};

use crate::{
    api::{KeyChange, NewKey, PullCommit, Signature, SignatureState, SigningKey, now_ms},
    auth::{Member, SERVER_PRINCIPAL},
    server::{App, Fail, Reply, new_id, refuse},
};

pub const MAX_KEY_BYTES: usize = 16 * 1024;
const ALLOWED: &str = "allowed_signers";
const REVOKED: &str = "revoked_signers";
const MAX_VIEW_COMMITS: usize = 10_000;
const MAX_LOG_BYTES: usize = 8 * 1024 * 1024;

pub struct ServerKey {
    pub path: PathBuf,
    public: String,
}

impl ServerKey {
    pub async fn open(data: &Path) -> Result<Self> {
        let path = std::path::absolute(data.join("signing_key"))?;
        if let Err(error) = fs::symlink_metadata(&path) {
            if error.kind() != ErrorKind::NotFound {
                return Err(error).context("checking the server signing key");
            }
            // Publish the complete private key without replacing a key created by another start.
            let temp = tempfile::tempdir_in(data).context("preparing the server signing key")?;
            let key = temp.path().join("key");
            keygen(&["-q", "-t", "ed25519", "-N", "", "-C", SERVER_PRINCIPAL, "-f"], &key).await?;
            fs::File::open(&key).and_then(|file| file.sync_all()).context("syncing the server signing key")?;
            match fs::hard_link(&key, &path) {
                Ok(()) => fs::File::open(data).and_then(|dir| dir.sync_all()).context("syncing the data directory")?,
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error).context("publishing the server signing key"),
            }
        }
        let meta = fs::symlink_metadata(&path).context("checking the server signing key")?;
        ensure!(
            meta.is_file() && meta.permissions().mode() & 0o7777 == 0o600,
            "{} must be a regular file with mode 0600",
            path.display()
        );
        let public = public_key(&keygen(&["-y", "-P", "", "-f"], &path).await?)?;
        ensure!(public.starts_with("ssh-ed25519 "), "{} must be an Ed25519 private key", path.display());
        Ok(Self { path, public })
    }
}

async fn keygen(args: &[&str], path: &Path) -> Result<String> {
    let output = Command::new("ssh-keygen")
        .args(args)
        .arg(path)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .context("running ssh-keygen for the server signing key")?;
    ensure!(output.status.success(), "ssh-keygen: {}", String::from_utf8_lossy(&output.stderr).trim());
    Ok(String::from_utf8(output.stdout)?)
}

pub async fn server_key(State(app): State<App>) -> String {
    format!("{}\n", app.signing_key.public)
}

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
    fn prepare<'a>(data: &Path, server_key: &str, keys: impl IntoIterator<Item = &'a SigningKey>) -> Result<Self> {
        let mut allowed = NamedTempFile::new_in(data).context("preparing allowed signers")?;
        let mut revoked = NamedTempFile::new_in(data).context("preparing revoked signers")?;
        writeln!(allowed, "{SERVER_PRINCIPAL} namespaces=\"git\" {server_key}").context("writing server signer")?;
        for key in keys {
            ensure!(key.key != server_key, "the server signing key is in the member key registry");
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
    TrustFiles::prepare(&app.config.data, &app.signing_key.public, &keys)?.publish(&app.config.data)
}

pub async fn commits(app: &App, repo: &str, range: &str) -> Result<Vec<PullCommit>> {
    timeout(Duration::from_secs(15), read_commits(app, repo, range))
        .await
        .context("timed out reading pull commit signatures")?
}

pub async fn blocker(app: &App, repo: &str, base: &str, head: &str) -> Result<Option<String>> {
    timeout(Duration::from_secs(15), async {
        let range = format!("{base}..{head}");
        let mut ids = app.git.at(repo, &log_args("--format=%H", &range));
        ids.arg("--");
        let (ids, verified) = tokio::try_join!(read_log(&mut ids), verification_log(app, repo, &range, None))?;
        // The policy has no display count limit. An output or time limit is an error, not a partial success.
        let cap = MAX_LOG_BYTES / 41; // A full SHA and its NUL take at least 41 bytes.
        let ids = log_fields::<1>(&ids, cap)?;
        let verified = log_fields::<4>(&verified, cap)?;
        let signatures = signatures(ids.into_iter().map(|[sha]| sha), verified)?;
        Ok(first_blocker(signatures.iter().map(|(sha, sig)| (*sha, sig))))
    })
    .await
    .context("timed out verifying pull commit signatures")?
}

pub fn first_blocker<'a>(mut signatures: impl Iterator<Item = (&'a str, &'a Signature)>) -> Option<String> {
    signatures.find_map(|(sha, signature)| {
        let reason = match signature.state {
            SignatureState::Verified if signature.signer.as_deref() == Some(SERVER_PRINCIPAL) => {
                "not signed by a registered member"
            }
            SignatureState::Verified => return None,
            SignatureState::Unsigned => "unsigned",
            SignatureState::Unverified => "unverified",
        };
        Some(format!("commit {} is {reason}", &sha[..7]))
    })
}

async fn read_commits(app: &App, repo: &str, range: &str) -> Result<Vec<PullCommit>> {
    let limit = format!("--max-count={}", MAX_VIEW_COMMITS + 1);
    // Keep commit-controlled text out of the stream used to determine signature state.
    let mut metadata = app.git.at(repo, &log_args("--format=%H%x00%an%x00%s", range));
    metadata.args([limit.as_str(), "--"]);
    let (metadata, verified) =
        tokio::try_join!(read_log(&mut metadata), verification_log(app, repo, range, Some(&limit)))?;
    let metadata = log_fields::<3>(&metadata, MAX_VIEW_COMMITS)?;
    let verified = log_fields::<4>(&verified, MAX_VIEW_COMMITS)?;
    let verified = signatures(metadata.iter().map(|[sha, _, _]| *sha), verified)?;
    Ok(metadata
        .into_iter()
        .zip(verified)
        .map(|([_, author, subject], (sha, signature))| PullCommit {
            sha: sha.to_owned(),
            subject: String::from_utf8_lossy(subject).into_owned(),
            author: String::from_utf8_lossy(author).into_owned(),
            signature,
        })
        .collect())
}

async fn verification_log(app: &App, repo: &str, range: &str, limit: Option<&str>) -> Result<Vec<u8>> {
    let data = std::path::absolute(&app.config.data)?;
    let mut trust_options = Vec::new();
    for (option, name) in [("gpg.ssh.allowedSignersFile=", ALLOWED), ("gpg.ssh.revocationFile=", REVOKED)] {
        let path = data.join(name);
        // Git can warn and still report a good signature when the revocation file is missing.
        let file = File::open(&path).await.with_context(|| format!("opening {}", path.display()))?;
        ensure!(file.metadata().await?.is_file(), "{} is not a regular file", path.display());
        let mut option = OsString::from(option);
        option.push(path);
        trust_options.extend([OsString::from("-c"), option]);
    }
    let mut verified = app.git.at(
        repo,
        &["-c", "gpg.ssh.program=ssh-keygen", "-c", "gpg.openpgp.program=false", "-c", "gpg.x509.program=false"],
    );
    // Git passes the commit time to ssh-keygen as local wall time without a zone.
    verified.env("TZ", "UTC").args(trust_options).args(log_args("--format=%H%x00%G?%x00%GS%x00%GF", range));
    verified.args(limit).arg("--");
    read_log(&mut verified).await
}

fn signatures<'a>(
    expected: impl ExactSizeIterator<Item = &'a [u8]>,
    verified: Vec<[&'a [u8]; 4]>,
) -> Result<Vec<(&'a str, Signature)>> {
    ensure!(expected.len() == verified.len(), "git log returned different numbers of commit records");
    let mut seen = BTreeSet::new();
    expected
        .zip(verified)
        .map(|(sha, [checked, status, signer, fingerprint])| {
            ensure!(sha == checked, "git log returned mismatched commit IDs");
            let sha = std::str::from_utf8(sha)?;
            ensure!(
                matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid git commit ID"
            );
            ensure!(seen.insert(sha), "git log returned duplicate commit ID {sha}");
            let fingerprint = std::str::from_utf8(fingerprint)?;
            let fingerprint = fingerprint.starts_with("SHA256:").then(|| fingerprint.to_owned());
            let state = match status {
                b"G" => SignatureState::Verified,
                b"N" => SignatureState::Unsigned,
                b"B" | b"U" | b"X" | b"Y" | b"R" | b"E" => SignatureState::Unverified,
                _ => anyhow::bail!("git returned an unknown signature status for {sha}"),
            };
            let signer = if matches!(state, SignatureState::Verified) {
                let signer = std::str::from_utf8(signer)?;
                ensure!(plain_principal(signer) && fingerprint.is_some(), "missing SSH verification details for {sha}");
                Some(signer.to_owned())
            } else {
                None
            };
            Ok((sha, Signature { state, signer, fingerprint }))
        })
        .collect()
}

fn log_args<'a>(format: &'a str, range: &'a str) -> [&'a str; 8] {
    ["log", "--no-show-signature", "--no-decorate", "--no-notes", "--topo-order", "-z", format, range]
}

async fn read_log(git: &mut Command) -> Result<Vec<u8>> {
    let mut child = git.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().context("starting git log")?;
    let stdout = child.stdout.take().context("git log has no stdout")?;
    let stderr = child.stderr.take().context("git log has no stderr")?;
    let (stdout, stderr, status) =
        tokio::try_join!(read_bounded(stdout, MAX_LOG_BYTES as u64), read_bounded(stderr, 64 * 1024), async {
            child.wait().await.context("waiting for git log")
        },)?;
    ensure!(status.success() && stderr.is_empty(), "git log ({status}): {}", String::from_utf8_lossy(&stderr).trim());
    Ok(stdout)
}

async fn read_bounded(input: impl AsyncRead + Unpin, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let len = input.take(limit + 1).read_to_end(&mut bytes).await?;
    ensure!(len as u64 <= limit, "git log exceeded its output limit");
    Ok(bytes)
}

fn log_fields<const N: usize>(log: &[u8], cap: usize) -> Result<Vec<[&[u8]; N]>> {
    if log.is_empty() {
        return Ok(Vec::new());
    }
    let log = log.strip_suffix(b"\0").context("unterminated git log record")?;
    let fields: Vec<_> = log.splitn(cap * N + 1, |&b| b == 0).collect();
    ensure!(fields.len() <= cap * N, "pull has more than {cap} commit records");
    let (records, rest) = fields.as_chunks::<N>();
    ensure!(rest.is_empty(), "incomplete git log record");
    Ok(records.to_vec())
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
    let server_key = &app.signing_key.public;
    if &key == server_key {
        return refuse(StatusCode::CONFLICT, "the server signing key cannot be registered");
    }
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
        TrustFiles::prepare(data, server_key, &keys)?.publish(data)?;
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
    let files = TrustFiles::prepare(data, server_key, keys.iter().chain(std::iter::once(&key)))?;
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
    let TrustFiles { allowed, revoked } = TrustFiles::prepare(data, &app.signing_key.public, &keys)?;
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
    fn the_server_signature_does_not_satisfy_member_signature_policy() {
        let sha = "1234567890123456789012345678901234567890";
        let signature = |signer: &str| Signature {
            state: SignatureState::Verified,
            signer: Some(signer.to_owned()),
            fingerprint: Some("SHA256:abc".into()),
        };
        assert_eq!(first_blocker([(sha, &signature("dev-a"))].into_iter()), None);
        assert_eq!(
            first_blocker([(sha, &signature(SERVER_PRINCIPAL))].into_iter()).as_deref(),
            Some("commit 1234567 is not signed by a registered member")
        );
    }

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
        TrustFiles::prepare(data.path(), "server key", [&key]).unwrap().publish(data.path()).unwrap();
        assert_eq!(std::fs::read(data.path().join(ALLOWED)).unwrap(), b"anthub namespaces=\"git\" server key\n");
        assert_eq!(std::fs::read(data.path().join(REVOKED)).unwrap(), b"");
    }
}
