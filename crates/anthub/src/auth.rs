//! Who is asking: members of the colony, by the credentials ants issued them. anthub keeps no accounts.
//!
//! A client signs a short statement with its NKey and sends it once with its user JWT, too long for every request
//! (about 20 KB); the answer is a session token, checked without a lookup.

#[cfg(unix)]
use ants_proto::{DeviceId, VerifiedUser, is_web, verified_jwt, verify_user_jwt};
use anyhow::{Context, Result, anyhow};
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde::{Deserialize, Serialize};

use crate::api::now_ms;

#[cfg(unix)]
use {
    crate::config::Config,
    anyhow::{bail, ensure},
    ring::hmac,
    std::path::Path,
};

#[cfg(unix)]
pub const SERVER_PRINCIPAL: &str = "anthub";

/// How long a session token lasts, in seconds.
#[cfg(unix)]
const SESSION: u64 = 15 * 60;
/// How far a sign-in's time may be from the server's, in seconds.
#[cfg(unix)]
const SKEW: u64 = 60;

/// A member of the colony.
#[cfg(unix)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    pub name: String,
    pub human: bool,
    pub admin: bool,
    key: String,
    issued_at: u64,
    expires_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SignIn {
    jwt: String,
    at: u64,
    signature: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Session {
    pub name: String,
    pub token: String,
    pub expires_at: u64,
}

fn now() -> u64 {
    now_ms().unsigned_abs() / 1000
}

fn statement(url: &str, at: u64) -> Vec<u8> {
    format!("anthub-sign-in\n{url}\n{at}").into_bytes()
}

impl SignIn {
    /// Sign in to the server at `url` with a credentials file of `ants auth`.
    pub fn new(creds: &str, url: &str) -> Result<Self> {
        let block = |kind: &str| {
            let (_, rest) = creds.split_once(&format!("-----BEGIN {kind}-----"))?;
            Some(rest.lines().nth(1)?.trim())
        };
        let jwt = block("NATS USER JWT").context("no user JWT in the credentials file")?;
        let seed = block("USER NKEY SEED").context(
            "no key in the credentials file: `ants keys unstore FILE` writes it back from the OS credential store",
        )?;
        let key = KeyPair::from_seed(seed).map_err(|e| anyhow!("the credentials file's key: {e}"))?;
        let at = now();
        let signature = key.sign(&statement(url, at)).map_err(|e| anyhow!("signing in: {e}"))?;
        Ok(Self { jwt: jwt.to_owned(), at, signature: BASE64URL_NOPAD.encode(&signature) })
    }

    #[cfg(unix)]
    pub fn account(&self) -> Result<String> {
        Ok(verified_jwt(&self.jwt)?.0.iss)
    }

    #[cfg(unix)]
    fn verify(&self, config: &Config) -> Result<Member> {
        ensure!(self.at.abs_diff(now()) <= SKEW, "signed in too long ago, or a clock is wrong");
        let user = verify_user_jwt(&self.jwt, config.accounts.iter().map(String::as_str), now())?;
        user.check_signature(&statement(&config.url, self.at), &self.signature)
            .context("not signed by these credentials for this server's url")?;
        let (_, claims) = verified_jwt(&self.jwt)?;
        member(&user, &claims)
    }
}

/// The ant or human `user` is. No tag of a user JWT says what it was issued to, but only an ant and a human may write
/// notes as themselves: webhooks, hosts, leaf nodes and observers may not.
#[cfg(unix)]
fn member(user: &VerifiedUser, claims: &serde_json::Value) -> Result<Member> {
    let name = user.id.to_string();
    ensure!(name != SERVER_PRINCIPAL, "{SERVER_PRINCIPAL} is reserved for the server");
    let tags = || user.tags.iter().map(String::as_str);
    let notes = format!("ants.notes.*.{}", user.id);
    let writes = claims["nats"]["pub"]["allow"].as_array().is_some_and(|all| all.iter().any(|s| *s == *notes));
    if !writes || is_web(tags()) {
        bail!("{} is neither an ant nor a human's CLI", user.id);
    }
    Ok(Member {
        name,
        human: DeviceId::from_tags(tags()).is_some(),
        admin: user.is_admin(),
        key: user.public_key.clone(),
        issued_at: user.issued_at.unwrap_or(0),
        expires_at: user.expires_at.unwrap_or(u64::MAX).min(now() + SESSION),
    })
}

/// Issues and checks session tokens.
#[cfg(unix)]
pub struct Sessions(hmac::Key);

#[cfg(unix)]
impl Sessions {
    /// With the key kept in `file`, made on first use.
    pub fn open(file: &Path) -> Result<Self> {
        if !file.exists() {
            let mut key = [0; 32];
            ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut key)
                .map_err(|_| anyhow!("no randomness"))?;
            write_private(file, &key)?;
        }
        let key = std::fs::read(file)?;
        ensure!(key.len() == 32, "{} is no session key", file.display());
        Ok(Self(hmac::Key::new(hmac::HMAC_SHA256, &key)))
    }

    pub fn start(&self, sign_in: &SignIn, config: &Config) -> Result<Session> {
        let member = sign_in.verify(config)?;
        check_revoked(&member, config)?;
        let body = BASE64URL_NOPAD.encode(&serde_json::to_vec(&member)?);
        let tag = BASE64URL_NOPAD.encode(hmac::sign(&self.0, body.as_bytes()).as_ref());
        Ok(Session { name: member.name, token: format!("{body}.{tag}"), expires_at: member.expires_at })
    }

    pub fn check(&self, token: &str, config: &Config) -> Result<Member> {
        let (body, tag) = token.split_once('.').context("not a session token")?;
        let tag = BASE64URL_NOPAD.decode(tag.as_bytes())?;
        hmac::verify(&self.0, body.as_bytes(), &tag).map_err(|_| anyhow!("not a session token of this server"))?;
        let member: Member = serde_json::from_slice(&BASE64URL_NOPAD.decode(body.as_bytes())?)?;
        ensure!(member.name != SERVER_PRINCIPAL, "{SERVER_PRINCIPAL} is reserved for the server");
        ensure!(member.expires_at > now(), "session expired");
        check_revoked(&member, config)?;
        Ok(member)
    }
}

/// Refuse a member whose credentials `ants auth revoke` revoked. An unreadable list refuses everyone.
#[cfg(unix)]
fn check_revoked(member: &Member, config: &Config) -> Result<()> {
    #[derive(Deserialize)]
    struct Revoked {
        key: String,
        revoked_at: u64,
    }
    let Some(file) = &config.revoked else { return Ok(()) };
    let list = match std::fs::read(file) {
        Ok(list) => list,
        // `ants auth` writes the file with the first revocation.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).context("reading the revoked credentials"),
    };
    let list: Vec<Revoked> = serde_json::from_slice(&list).context("reading the revoked credentials")?;
    let revoked = list.iter().any(|r| r.key == member.key && member.issued_at <= r.revoked_at);
    ensure!(!revoked, "the credentials of {} are revoked", member.name);
    Ok(())
}

/// Write a new file only its owner reads.
#[cfg(unix)]
pub fn write_private(file: &Path, bytes: &[u8]) -> Result<()> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(file)?;
    Ok(file.write_all(bytes)?)
}
