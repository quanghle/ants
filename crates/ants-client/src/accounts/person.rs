//! Person-level calls accept a hosted device JWT or the temporary accounts JWT.
use super::*;
use ants_proto::DeviceId;

#[derive(Debug, Deserialize)]
pub struct LinkedProvider {
    pub provider: Provider,
    pub linked_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct Profile {
    pub person_id: PersonId,
    pub handle: String,
    pub providers: Vec<LinkedProvider>,
    pub colonies: Vec<Membership>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    Web,
    Terminal,
}

#[derive(Debug, Deserialize)]
pub struct Device {
    pub colony: String,
    pub name: String,
    pub device_id: DeviceId,
    pub public_key: String,
    pub kind: DeviceKind,
    pub admin: bool,
    pub label: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub fn me() -> HttpRequest<Profile> {
    request("GET", "/v1/me", Value::Null)
}

pub fn delete_person() -> HttpRequest<Action> {
    request("DELETE", "/v1/me", Value::Null)
}

pub fn unlink_provider(provider: Provider) -> HttpRequest<Action> {
    request("DELETE", format!("/v1/providers/{}", provider.name()), Value::Null)
}

pub fn devices() -> HttpRequest<Vec<Device>> {
    request("GET", "/v1/devices", Value::Null)
}

pub fn revoke_device(bus_pub: &str, public_key: &str) -> HttpRequest<()> {
    request("DELETE", format!("/v1/devices/{}/{}", encode(bus_pub), encode(public_key)), Value::Null)
}
