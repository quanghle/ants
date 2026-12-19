//! Shared handle and team name rules.

pub const RESERVED_NAMES: &[&str] = &[
    "system-messenger",
    "system-sage",
    "messenger",
    "sage",
    "channel-manager",
    "signer",
    "keeper",
    "revoked",
    "bootstrap",
    "auth",
    "login",
    "logout",
    "pair",
    "invite",
    "invites",
    "welcome",
    "new",
    "settings",
    "account",
    "accounts",
    "colonies",
    "colony",
    "devices",
    "providers",
    "assets",
    "static",
    "site.json",
    "version.json",
    "csp",
    "shell.html",
    "_",
    ".well-known",
    "well-known",
    "api",
    "releases",
    "anthub",
    "health",
    "healthz",
    "metrics",
    "git",
    "ssh",
    "webhooks",
    "admin",
    "org",
    "orgs",
    "repo",
    "repos",
    "user",
    "users",
    "explore",
    "search",
    "help",
    "docs",
    "status",
    "raw",
    "blobs",
    "issues",
    "pulls",
];

/// Anthub's marketing routes on the shared origin: never a new handle, colony or team, but an owner already holding
/// one keeps it, and repository names stay free of them.
pub const CLAIM_RESERVED_NAMES: &[&str] = &["features", "pricing", "enterprise", "security", "blog"];

pub fn is_reserved(name: &str) -> bool {
    RESERVED_NAMES.contains(&name)
}

/// Whether a new handle, colony or team may not take `name`: [`RESERVED_NAMES`] and [`CLAIM_RESERVED_NAMES`].
pub fn is_claim_reserved(name: &str) -> bool {
    is_reserved(name) || CLAIM_RESERVED_NAMES.contains(&name)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NameError {
    #[error("reserved name")]
    Reserved,
    #[error("expected 1–39 lowercase ASCII letters or digits with optional single interior hyphens")]
    Syntax,
}

/// Checks the name of an existing handle, colony or team: [`validate_claim`] checks a new one.
pub fn validate_name(name: &str) -> Result<(), NameError> {
    if is_reserved(name) {
        return Err(NameError::Reserved);
    }
    if !(1..=39).contains(&name.len())
        || name
            .split('-')
            .any(|part| part.is_empty() || !part.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()))
    {
        return Err(NameError::Syntax);
    }
    Ok(())
}

/// Checks the name a new handle, colony or team claims.
pub fn validate_claim(name: &str) -> Result<(), NameError> {
    if CLAIM_RESERVED_NAMES.contains(&name) {
        return Err(NameError::Reserved);
    }
    validate_name(name)
}
