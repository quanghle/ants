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

pub fn is_reserved(name: &str) -> bool {
    RESERVED_NAMES.contains(&name)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NameError {
    #[error("reserved name")]
    Reserved,
    #[error("expected 1–39 lowercase ASCII letters or digits with optional single interior hyphens")]
    Syntax,
}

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
