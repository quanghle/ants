//! Device JWTs and request signatures; credentials never create a session.

use crate::{ApiResult, failure};
use ants_daemon::secrets::creds::{Finding, Kind};
use ants_proto::api::{Capability, CursorPrincipal, ErrorCode, Role, signing_bytes};
use ants_proto::{DeviceId, PermissionsVersion, SERVER_TAG, SIGNER_TAG, UserId, VerifiedUser, is_web, verify_user_jwt};
use chrono::{DateTime, Utc};
use hyper::header::HeaderMap;
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct Principal {
    pub user: VerifiedUser,
    pub role: Role,
    pub device: Option<DeviceId>,
    pub assistant_of: Option<UserId>,
}

impl Principal {
    pub fn role_id(&self) -> String {
        if let Some(device) = self.device { format!("device:{device}") } else { format!("user:{}", self.user.id) }
    }

    pub fn verify(
        jwt: &str,
        account: &str,
        headers: &HeaderMap,
        method: &str,
        path: &str,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> ApiResult<Self> {
        let now_secs = u64::try_from(now.timestamp()).unwrap_or_default();
        let user = verify_user_jwt(jwt, [account], now_secs).map_err(|error| match error {
            ants_proto::JwtError::Expired(_) => failure(ErrorCode::Expired),
            _ => failure(ErrorCode::BadSignature),
        })?;
        let timestamp = header(headers, "x-ants-timestamp")?;
        let timestamp_time = DateTime::parse_from_rfc3339(timestamp).map_err(|_| failure(ErrorCode::InvalidRequest))?;
        if timestamp_time.offset().local_minus_utc() != 0 || !timestamp.ends_with('Z') {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if (timestamp_time.with_timezone(&Utc) - now).num_milliseconds().abs() > 120_000 {
            let mut error = failure(ErrorCode::ClockSkew);
            error.server_time = Some(now);
            return Err(error);
        }
        let nonce = header(headers, "x-ants-nonce")?;
        if Uuid::parse_str(nonce).ok().is_none_or(|id| id.get_version_num() != 4 || id.to_string() != nonce) {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        user.check_signature(
            &signing_bytes(method, path, body, timestamp, nonce),
            header(headers, "x-ants-signature")?,
        )
        .map_err(|_| failure(ErrorCode::BadSignature))?;
        let finding = Finding::from_jwt(jwt).map_err(|_| failure(ErrorCode::BadSignature))?;
        let tags = || user.tags.iter().map(String::as_str);
        let role = if tags().any(|tag| tag == SERVER_TAG) {
            if finding.kind != Kind::Server {
                return Err(failure(ErrorCode::BadSignature));
            }
            Role::Server
        } else if tags().any(|tag| tag == SIGNER_TAG) {
            Role::Signer
        } else if tags().any(|tag| tag.starts_with("ants-directory-reader:")) {
            Role::DirectoryReader
        } else {
            match finding.kind {
                Kind::Human if finding.web => Role::Web,
                Kind::Human if finding.admin => Role::Admin,
                Kind::Human => Role::Human,
                Kind::Assistant { .. } => Role::AssistantOf,
                Kind::Ant => Role::Ant,
                Kind::Webhook { .. } => Role::Webhook,
                Kind::Observer => Role::Observer,
                Kind::Forge => Role::Forge,
                Kind::Keeper => Role::Keeper,
                Kind::Host { .. } => Role::Host,
                Kind::Server => return Err(failure(ErrorCode::BadSignature)),
                _ => return Err(failure(ErrorCode::Forbidden)),
            }
        };
        let version = PermissionsVersion::from_tags(tags());
        if !matches!(role, Role::Web)
            && !matches!(finding.kind, Kind::Bootstrap)
            && version != Some(ants_proto::PERMISSIONS_VERSION)
        {
            return Err(failure(ErrorCode::VersionMismatch));
        }
        let device = DeviceId::from_tags(tags());
        if matches!(role, Role::Human | Role::Admin | Role::Web) && device.is_none() {
            return Err(failure(ErrorCode::BadSignature));
        }
        if is_web(tags()) && finding.admin {
            return Err(failure(ErrorCode::BadSignature));
        }
        Ok(Self { assistant_of: user.assistant_of(), device, user, role })
    }

    pub fn cursor(&self) -> CursorPrincipal {
        CursorPrincipal {
            kind: serde_json::to_value(self.role).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default(),
            name: self.user.id.to_string(),
            device: self.device.map(|device| device.to_string()),
        }
    }

    pub fn owns(&self, human: &str) -> bool {
        self.user.id.as_str() == human
            || self.assistant_of.as_ref().is_some_and(|of| of.as_str() == human)
            || self.role == Role::Server
    }

    pub fn capabilities(&self) -> Vec<Capability> {
        use Capability::*;
        let mut capabilities = match self.role {
            Role::Human | Role::Admin => vec![
                TasksRead,
                TrailsRead,
                Taskread,
                HomeRead,
                TeamsWrite,
                MessagingWrite,
                ThreadStatesRead,
                ThreadStatesWrite,
                DeviceKeysRead,
                DeviceKeysWrite,
            ],
            Role::Web => vec![TasksRead, TrailsRead, Taskread, HomeRead, TeamsWrite, MessagingWrite, ThreadStatesRead],
            Role::Ant | Role::AssistantOf => {
                vec![TasksRead, TrailsRead, TeamsWrite, MessagingWrite, ThreadStatesRead, DeviceKeysRead]
            }
            Role::Forge => vec![TasksRead, Forge, Revocations],
            Role::Server => vec![
                TasksRead,
                TrailsRead,
                Taskread,
                HomeRead,
                TeamsWrite,
                MessagingWrite,
                ThreadStatesRead,
                ThreadStatesWrite,
                Admin,
                Forge,
                Revocations,
                DeviceKeysRead,
                DeviceKeysWrite,
            ],
            Role::Signer => vec![Revocations],
            Role::Keeper => vec![TasksRead, TrailsRead, TeamsWrite],
            Role::DirectoryReader => vec![DirectoryRead],
            _ => Vec::new(),
        };
        if self.role == Role::Admin {
            capabilities.push(Admin);
        }
        capabilities
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> ApiResult<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok()).ok_or_else(|| failure(ErrorCode::Unauthenticated))
}
