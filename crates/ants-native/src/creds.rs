//! Credential file blocks; only the signing and encryption references are recognized.

use crate::SERVICE;

const JWT: &str = "NATS USER JWT";
const SEED: &str = "USER NKEY SEED";
const STORED: &str = "ANTS STORED NKEY";
const XSEED: &str = "ANTS XKEY SEED";
const XSTORED: &str = "ANTS STORED XKEY";

/// A seed inline in a file or referenced by public key in the OS store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seed<'a> {
    /// The inline seed.
    File(&'a str),
    /// The public key under which the seed is stored.
    Stored(&'a str),
}

/// The first nonempty line after a matching opening marker, as the existing Ants files are written.
pub fn block<'a>(text: &'a str, marker: &str) -> Option<&'a str> {
    let mut lines = text.lines().map(str::trim);
    lines.find(|line| line.starts_with("---") && line.contains(marker))?;
    lines.find(|line| !line.is_empty()).filter(|line| !line.starts_with("---"))
}

/// The JWT of a file's text.
pub fn jwt(text: &str) -> Option<&str> {
    block(text, &format!("BEGIN {JWT}"))
}

/// The signing seed or reference, inline first as in existing Ants writers.
pub fn seed(text: &str) -> Option<Seed<'_>> {
    block(text, &format!("BEGIN {SEED}"))
        .map(Seed::File)
        .or_else(|| block(text, &format!("BEGIN {STORED}")).map(Seed::Stored))
}

/// The encryption seed or reference, separate from the signing key.
pub fn xkey(text: &str) -> Option<Seed<'_>> {
    block(text, &format!("BEGIN {XSEED}"))
        .map(Seed::File)
        .or_else(|| block(text, &format!("BEGIN {XSTORED}")).map(Seed::Stored))
}

/// Read the complete signing snapshot; duplicate, conflicting, empty or malformed signing blocks are errors.
pub fn signing(text: &str) -> Result<(&str, Seed<'_>), &'static str> {
    let mut jwt = None;
    let mut seeds = Vec::new();
    let mut lines = text.lines().map(str::trim);
    while let Some(line) = lines.next() {
        let Some(marker) = line.strip_prefix("-----BEGIN ").and_then(|s| s.strip_suffix("-----")) else {
            continue;
        };
        if !matches!(marker, JWT | SEED | STORED) {
            continue;
        }
        let value = lines.find(|line| !line.is_empty()).unwrap_or("");
        if value.is_empty() || value.starts_with("---") || value.chars().any(char::is_whitespace) {
            return Err("empty or malformed credential block");
        }
        let end = lines.find(|line| !line.is_empty()).unwrap_or("");
        if end != format!("------END {marker}------") && end != format!("-----END {marker}-----") {
            return Err("unclosed credential block");
        }
        match marker {
            JWT if jwt.is_none() => jwt = Some(value),
            JWT => return Err("duplicate credential JWT"),
            SEED => seeds.push(Seed::File(value)),
            STORED => seeds.push(Seed::Stored(value)),
            _ => {}
        }
    }
    let jwt = jwt.ok_or("no credential JWT")?;
    if seeds.len() != 1 {
        return Err("missing or conflicting credential signing block");
    }
    Ok((jwt, seeds.remove(0)))
}

/// The text nats tools write, with an inline signing seed.
pub fn text(jwt: &str, seed: &str) -> String {
    format!(
        "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n\
         ************************* IMPORTANT *************************\n\
         NKEY Seed printed below can be used to sign and prove identity.\n\
         NKEYs are sensitive and should be treated as secrets.\n\n\
         -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n\n\
         *************************************************************\n"
    )
}

/// The text Ants writes for an OS-store signing reference.
pub fn stored_text(jwt: &str, key: &str) -> String {
    format!(
        "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n\
         ************************* IMPORTANT *************************\n\
         The NKEY seed of this user is not in this file but in the OS credential store,\n\
         under the service \"{SERVICE}\" and the public key below. Ants reads it; Anthub can read it\n\
         only after an explicit OS-store grant (macOS: https://github.com/quanghle/ants/blob/main/docs/auth.md#macos-grant-anthub-access).\n\
         `ants keys unstore FILE` moves it back into the file.\n\n\
         -----BEGIN ANTS STORED NKEY-----\n{key}\n------END ANTS STORED NKEY------\n\n\
         *************************************************************\n"
    )
}

/// An encryption-key block; nats tools ignore it.
pub fn xkey_block(seed: Seed<'_>) -> String {
    match seed {
        Seed::File(seed) => format!(
            "\n************************* IMPORTANT *************************\n\
             The XKEY seed below opens the messages sealed for this device: only ants reads it.\n\n\
             -----BEGIN ANTS XKEY SEED-----\n{seed}\n------END ANTS XKEY SEED------\n"
        ),
        Seed::Stored(key) => format!(
            "\n************************* IMPORTANT *************************\n\
             The XKEY seed of this device is in the OS credential store under the public key below: only ants reads it.\n\n\
             -----BEGIN ANTS STORED XKEY-----\n{key}\n------END ANTS STORED XKEY------\n"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::{Seed, stored_text, xkey_block};

    #[test]
    fn stored_guidance_distinguishes_the_granted_signer_from_the_private_encryption_key() {
        let signing = stored_text("jwt", "U...");
        assert!(signing.contains("Ants reads it; Anthub can read it\nonly after an explicit OS-store grant"));
        assert!(signing.contains("https://github.com/quanghle/ants/blob/main/docs/auth.md#macos-grant-anthub-access"));
        assert!(!signing.contains("only ants reads it"));
        let encryption = xkey_block(Seed::Stored("X..."));
        assert!(encryption.contains("only ants reads it"));
        assert!(!encryption.contains("Anthub"));
    }
}
