//! OpenSSH public key and principal validation shared by the client and server.

use anyhow::{Context, Result, ensure};
use data_encoding::BASE64;

pub const MAX_KEY_BYTES: usize = 16 * 1024;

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
