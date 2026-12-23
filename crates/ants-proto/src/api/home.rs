//! Home and independently verifiable assistant authority; shared with Web and the CLI.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The assistant basis for marks. Included and conclusive exclusion can supply a count; uncertainty never does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AssistantBasis {
    Included { ant: String, key: String },
    Excluded,
    Unavailable,
}

/// One named authority lookup; confirmed absence is not an unavailable or failed lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Lookup<T> {
    Present { key: String, revision: u64, value: T },
    Absent { key: String, revision: u64 },
    Unavailable { key: String },
    NotQueried,
}

/// Current revocation status for the exact public key of the assistant record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum KeyStatus {
    Unrevoked { key: String, revision: u64, epoch: u64 },
    Revoked { key: String, revision: u64, epoch: u64 },
    Unavailable { key: String },
    NotQueried,
}

/// The scoped original signed records, in unpadded base64url, with current named observations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HomeEvidence {
    pub grant: Lookup<String>,
    pub record: Lookup<String>,
    pub key_status: KeyStatus,
    pub authorization_epoch: u64,
}

/// Home item priority, shared by clients rather than recomputed by the page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HomeReason {
    Approval,
    Question,
    Stuck,
    Task,
    Message,
    Mention,
    Reminder,
    Finished,
}

/// One attention item. The remaining detail is available through its ordinary read route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HomeItem {
    pub why: HomeReason,
    pub thread: String,
    pub at: DateTime<Utc>,
    pub latest: DateTime<Utc>,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub who: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub count: u64,
    pub also: Vec<(HomeReason, u64)>,
}

/// One atomic result for GET and every SSE Home snapshot/change. `count` is unavailable when its basis is uncertain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Home {
    pub colony: String,
    pub human: String,
    pub epoch: u64,
    pub revision: u64,
    pub authorization_epoch: u64,
    pub observed_at: DateTime<Utc>,
    pub basis: AssistantBasis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    pub items: Vec<HomeItem>,
    pub evidence: HomeEvidence,
}

impl Home {
    /// The count only when independently verified evidence agrees with the server's included or excluded basis.
    pub fn available_count(&self, account: &str, now: DateTime<Utc>) -> Result<Option<u64>, &'static str> {
        match self.verify(account, now)? {
            basis @ (AssistantBasis::Included { .. } | AssistantBasis::Excluded) if basis == self.basis => {
                Ok(self.count)
            }
            _ => Ok(None),
        }
    }

    /// Independently verify the original grant and current assistant record against the caller's trusted account.
    /// The result is the basis to use for display, never a count taken from an unverified envelope.
    pub fn verify(&self, account: &str, now: DateTime<Utc>) -> Result<AssistantBasis, &'static str> {
        if self.authorization_epoch != self.evidence.authorization_epoch {
            return Err("home authorization epoch disagrees");
        }
        let human: crate::UserId = self.human.parse().map_err(|_| "invalid home human")?;
        let grant_key = crate::assistant_grant_key(&human);
        let grant = match &self.evidence.grant {
            Lookup::Present { key, value, .. } if key == &grant_key => {
                let bytes = decode_evidence(value)?;
                match serde_json::from_slice::<crate::AssistantGrant>(&bytes) {
                    Ok(grant) => grant,
                    Err(_) => {
                        return if self.evidence.record == Lookup::NotQueried
                            && self.evidence.key_status == KeyStatus::NotQueried
                        {
                            Ok(AssistantBasis::Excluded)
                        } else {
                            Err("lookup after malformed grant")
                        };
                    }
                }
            }
            Lookup::Absent { key, .. } if key == &grant_key => {
                return if self.evidence.record == Lookup::NotQueried
                    && self.evidence.key_status == KeyStatus::NotQueried
                {
                    Ok(AssistantBasis::Excluded)
                } else {
                    Err("lookup after absent grant")
                };
            }
            Lookup::Unavailable { key } if key == &grant_key => {
                return if self.evidence.record == Lookup::NotQueried
                    && self.evidence.key_status == KeyStatus::NotQueried
                {
                    Ok(AssistantBasis::Unavailable)
                } else {
                    Err("lookup after unavailable grant")
                };
            }
            _ => return Err("invalid grant lookup"),
        };
        let verified = grant.verify(&grant_key, account, now).map_err(|_| "invalid assistant grant")?;
        let Some(ref ant) = verified.assistant else {
            return if self.evidence.record == Lookup::NotQueried && self.evidence.key_status == KeyStatus::NotQueried {
                Ok(AssistantBasis::Excluded)
            } else {
                Err("lookup after withdrawal")
            };
        };
        let record_key = crate::assistant_record_key(ant);
        let record = match &self.evidence.record {
            Lookup::Present { key, value, .. } if key == &record_key => decode_record::<crate::AssistantRecord>(value)?,
            Lookup::Absent { key, .. } if key == &record_key => {
                return if self.evidence.key_status == KeyStatus::NotQueried {
                    Ok(AssistantBasis::Excluded)
                } else {
                    Err("key lookup after absent record")
                };
            }
            Lookup::Unavailable { key } if key == &record_key => {
                return if self.evidence.key_status == KeyStatus::NotQueried {
                    Ok(AssistantBasis::Unavailable)
                } else {
                    Err("key lookup after unavailable record")
                };
            }
            _ => return Err("invalid assistant record lookup"),
        };
        let user = record
            .verify(ant, [account], u64::try_from(now.timestamp()).map_err(|_| "invalid observation time")?)
            .map_err(|_| "invalid assistant record")?;
        if !verified.honours(ant, crate::AssistantOf::from_tags(user.tags.iter().map(String::as_str)).as_ref()) {
            return if self.evidence.key_status == KeyStatus::NotQueried {
                Ok(AssistantBasis::Excluded)
            } else {
                Err("key lookup after invalid assistant claim")
            };
        }
        match &self.evidence.key_status {
            KeyStatus::Unrevoked { key, epoch, .. }
                if key == &user.public_key && *epoch == self.authorization_epoch =>
            {
                Ok(AssistantBasis::Included { ant: ant.to_string(), key: user.public_key })
            }
            KeyStatus::Revoked { key, epoch, .. } if key == &user.public_key && *epoch == self.authorization_epoch => {
                Ok(AssistantBasis::Excluded)
            }
            KeyStatus::Unavailable { key } if key == &user.public_key => Ok(AssistantBasis::Unavailable),
            _ => Err("invalid assistant key status"),
        }
    }
}

fn decode_record<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, &'static str> {
    let bytes = decode_evidence(value)?;
    serde_json::from_slice(&bytes).map_err(|_| "invalid evidence record")
}

fn decode_evidence(value: &str) -> Result<Vec<u8>, &'static str> {
    data_encoding::BASE64URL_NOPAD.decode(value.as_bytes()).map_err(|_| "invalid evidence encoding")
}
