//! Team creation, membership and per-colony web devices.
use super::*;

#[derive(Debug, Deserialize)]
pub struct Membership {
    pub colony: String,
    pub name: String,
    pub kind: ColonyKind,
    pub role: ColonyRole,
}

#[derive(Debug, Deserialize)]
pub struct Member {
    pub person_id: PersonId,
    pub handle: String,
    pub role: ColonyRole,
    pub joined_at: DateTime<Utc>,
}

pub fn create_colony(name: &str, proof: KeyProof<'_>) -> HttpRequest<ColonyCredentials> {
    let mut body = proof.body();
    body["name"] = json!(name);
    post("/v1/colonies", body)
}

pub fn enroll_web(bus_pub: &str, proof: KeyProof<'_>) -> HttpRequest<ColonyCredentials> {
    post(format!("{}/devices/web", colony(bus_pub)), proof.body())
}

pub fn delete_colony(bus_pub: &str) -> HttpRequest<Action> {
    request("DELETE", colony(bus_pub), Value::Null)
}

pub fn members(bus_pub: &str) -> HttpRequest<Vec<Member>> {
    request("GET", format!("{}/members", colony(bus_pub)), Value::Null)
}

pub fn set_role(bus_pub: &str, person_id: PersonId, role: ColonyRole) -> HttpRequest<()> {
    request("PUT", format!("{}/members/{person_id}/role", colony(bus_pub)), json!({"role":role}))
}

pub fn remove_member(bus_pub: &str, person_id: PersonId) -> HttpRequest<()> {
    request("DELETE", format!("{}/members/{person_id}", colony(bus_pub)), Value::Null)
}
