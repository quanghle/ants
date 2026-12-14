//! Typed accounts failures. Preserve status even for non-JSON proxy responses.
use super::*;

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct ColonyRef {
    pub colony: String,
    pub name: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum AccountsErrorKind {
    Reserved,
    Taken,
    InvalidName,
    Expired,
    Replayed,
    WrongKey,
    IdentityMismatch,
    ProviderAlreadyLinked,
    StaleCheck,
    ClockSkew {
        server_time: DateTime<Utc>,
    },
    RateLimited,
    NotOwner,
    NotMember,
    LastOwner {
        colonies: Vec<ColonyRef>,
    },
    LastProvider,
    QuotaExceeded,
    NotFound,
    Conflict,
    Unavailable,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, thiserror::Error)]
#[error("accounts HTTP {status} {kind:?}")]
pub struct AccountsError {
    pub status: u16,
    pub kind: AccountsErrorKind,
}

pub fn parse<T: serde::de::DeserializeOwned>(status: u16, body: &[u8]) -> Result<T, AccountsError> {
    if (200..300).contains(&status) {
        return serde_json::from_slice(if body.is_empty() { b"null" } else { body })
            .map_err(|_| AccountsError { status, kind: AccountsErrorKind::Unknown });
    }
    let kind = serde_json::from_slice(body).unwrap_or(match status {
        404 => AccountsErrorKind::NotFound,
        429 => AccountsErrorKind::RateLimited,
        502..=504 => AccountsErrorKind::Unavailable,
        _ => AccountsErrorKind::Unknown,
    });
    Err(AccountsError { status, kind })
}
