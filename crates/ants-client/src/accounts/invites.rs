//! Only creation discloses the plaintext invitation token.
use super::*;

#[derive(Debug, Deserialize)]
pub struct CreatedInvite {
    pub invite_id: String,
    pub token: String,
    pub expires_at: DateTime<Utc>,
    pub max_uses: u32,
}

#[derive(Debug, Deserialize)]
pub struct PendingInvite {
    pub invite_id: String,
    pub expires_at: DateTime<Utc>,
    pub max_uses: u32,
    pub uses: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InviteStatus {
    Valid,
    Expired,
    Revoked,
    Used,
}

#[derive(Debug, Deserialize)]
pub struct Preview {
    pub colony: String,
    pub name: String,
    pub inviter_handle: String,
    pub expires_at: DateTime<Utc>,
    pub status: InviteStatus,
}

pub fn create_invite(bus_pub: &str) -> HttpRequest<CreatedInvite> {
    post(format!("{}/invites", colony(bus_pub)), json!({}))
}

pub fn invites(bus_pub: &str) -> HttpRequest<Vec<PendingInvite>> {
    request("GET", format!("{}/invites", colony(bus_pub)), Value::Null)
}

pub fn withdraw_invite(bus_pub: &str, id: &str) -> HttpRequest<()> {
    request("DELETE", format!("{}/invites/{}", colony(bus_pub), encode(id)), Value::Null)
}

pub fn preview_invite(token: &str) -> HttpRequest<Preview> {
    request("GET", format!("/v1/invites/{}", encode(token)), Value::Null)
}

pub fn accept_invite(token: &str, proof: KeyProof<'_>) -> HttpRequest<ColonyCredentials> {
    post(format!("/v1/invites/{}/accept", encode(token)), proof.body())
}
