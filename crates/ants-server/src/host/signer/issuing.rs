//! Hosted credentials and the registry used to authorize renewals. A human's old key, person and device are
//! checked in the same transaction that issues the replacement.

use std::path::Path;

use ants_proto::accounts::{ColonyMember, PersonId, PersonTag};
use ants_proto::{ADMIN_TAG, DeviceId, DeviceKey, Permissions, RenewRequest, UserId, WEB_TAG};
use anyhow::{Context as _, Result, ensure};
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::db;
use super::envelope::{Kek, Kind};
use crate::auth;
use crate::credentials::issued::{Issued, Kind as IssuedKind};

const DAY: u64 = 86_400;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Human {
    pub(super) name: UserId,
    pub(super) person_id: PersonId,
    pub(super) public_key: String,
    pub(super) device_id: DeviceId,
    pub(super) web: bool,
    #[serde(default)]
    pub(super) admin: bool,
    pub(super) xkey: Option<DeviceKey>,
    pub(super) label: Option<String>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ServiceRole {
    Forge,
    Keeper,
    ChannelManager,
    Host,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Service {
    pub(super) role: ServiceRole,
    pub(super) public_key: String,
    pub(super) ttl_seconds: Option<u64>,
    pub(super) machine: Option<ants_proto::Machine>,
    /// The same request identifier returns the JWT already issued for that request.
    pub(super) request_id: ants_proto::Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Signed {
    pub(super) jwt: String,
    pub(super) expires_at: u64,
}

pub(super) fn digest(value: &impl Serialize) -> Result<ring::digest::Digest> {
    Ok(ring::digest::digest(&ring::digest::SHA256, &serde_json::to_vec(value)?))
}

pub(super) fn revoked(conn: &Connection, id: &str, key: &str) -> Result<bool> {
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM revoked WHERE colony_id=?1 AND key=?2)", [id, key], |r| r.get(0))?)
}

pub(super) fn previous(conn: &Connection, id: &str, key: &str) -> Result<Option<(Issued, String, Vec<u8>)>> {
    let row = conn
        .query_row("SELECT record, jwt, request_hash FROM issued WHERE colony_id=?1 AND key=?2", [id, key], |r| {
            Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()?;
    row.map(|(record, jwt, hash)| Ok((serde_json::from_str(&record)?, jwt, hash))).transpose()
}

pub(super) fn save(
    conn: &Connection,
    id: &str,
    record: &Issued,
    person: Option<PersonId>,
    signed: &Signed,
    hash: &[u8],
) -> Result<()> {
    conn.execute(
        "INSERT INTO issued (colony_id,key,person_id,record,jwt,request_hash) VALUES (?1,?2,?3,?4,?5,?6)
         ON CONFLICT(colony_id,key) DO UPDATE SET person_id=COALESCE(excluded.person_id,issued.person_id),
         record=excluded.record,jwt=excluded.jwt,request_hash=excluded.request_hash",
        params![id, record.key, person.map(|id| id.to_string()), serde_json::to_string(record)?, signed.jwt, hash],
    )?;
    Ok(())
}

pub(super) fn human(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    request: &Human,
    renewed_from: Option<&str>,
) -> Result<Signed> {
    auth::check_user_key(&request.public_key)?;
    auth::check_not_reserved(&request.name)?;
    ants_proto::accounts::reserved::validate_name(request.name.as_str())?;
    ensure!(
        !request.web || (!request.admin && request.xkey.is_none()),
        "web credentials cannot carry admin or an encryption key"
    );
    if let Some(label) = &request.label {
        crate::credentials::devices::check_label(label)?;
    }
    let colony = db::colony(conn, id)?;
    colony.require_live()?;
    let hash = digest(&(request, renewed_from))?;
    ensure!(!revoked(conn, id, &request.public_key)?, "credential key is revoked");
    let global = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM global_person_revocations WHERE person_id=?1)",
        [request.person_id.to_string()],
        |row| row.get::<_, bool>(0),
    )?;
    ensure!(!global, "person is globally revoked");
    if let Some((record, jwt, prior_hash)) = previous(conn, id, &request.public_key)? {
        ensure!(prior_hash == hash.as_ref(), "credential key already issued for another request");
        return Ok(Signed { jwt, expires_at: record.expires_at.context("hosted credential has no expiry")? });
    }

    let mut permissions = Permissions::for_human_device(&request.name, request.web);
    if request.admin {
        auth::merge_permissions(&mut permissions, Permissions::for_enrollment(&request.name));
    }
    let mut tags = vec![PersonTag::tag(&request.person_id), request.device_id.tag()];
    tags.extend(request.admin.then(|| ADMIN_TAG.to_owned()));
    tags.extend(request.web.then(|| WEB_TAG.to_owned()));
    tags.extend(request.xkey.as_ref().map(DeviceKey::tag));
    let account = colony.key(kek, Kind::Bus)?;
    let issued_at = auth::now()?;
    let expires_at = issued_at + if request.web { 7 } else { 30 } * DAY;
    let jwt = auth::user_jwt_at(
        &account,
        &request.public_key,
        request.name.as_str(),
        permissions,
        json!({ "tags": tags }),
        issued_at,
        Some(expires_at),
    )?;
    let signed = Signed { jwt, expires_at };
    let mut record = Issued::new(&request.public_key, request.name.as_str(), IssuedKind::Human, Some(expires_at))?
        .for_device(request.device_id, request.label.clone(), request.xkey.clone());
    record.admin = request.admin;
    record.web = request.web;
    record.renewed_from = renewed_from.map(str::to_owned);
    save(conn, id, &record, Some(request.person_id), &signed, hash.as_ref())?;
    Ok(signed)
}

pub(super) fn service(conn: &Connection, kek: &Kek, id: &str, request: &Service) -> Result<Signed> {
    service_with_clock(conn, kek, id, request, auth::now)
}

pub(super) fn service_with_clock(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    request: &Service,
    now: impl FnOnce() -> Result<u64>,
) -> Result<Signed> {
    auth::check_user_key(&request.public_key)?;
    let colony = db::colony(conn, id)?;
    colony.require_live()?;
    ensure!(!revoked(conn, id, &request.public_key)?, "credential key is revoked");
    let hash = digest(request)?;
    let request_id = request.request_id.to_string();
    if let Some((prior_hash, signed)) = conn
        .query_row(
            "SELECT request_hash,signed FROM service_requests WHERE colony_id=?1 AND request_id=?2",
            params![id, request_id],
            |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        ensure!(prior_hash == hash.as_ref(), "service request identifier reused with different fields");
        return Ok(serde_json::from_str(&signed)?);
    }
    ensure!(
        matches!(request.role, ServiceRole::Host) == request.machine.is_some(),
        "a host service key must name a machine"
    );
    let (name, kind, permissions) = match request.role {
        ServiceRole::Forge => ("forge".into(), IssuedKind::Forge, Permissions::for_forge()),
        ServiceRole::Keeper => ("keeper".into(), IssuedKind::Keeper, Permissions::for_keeper(true)),
        ServiceRole::ChannelManager => {
            ("channel-manager".into(), IssuedKind::ChannelManager, Permissions::for_channel_manager())
        }
        ServiceRole::Host => {
            let machine = request.machine.as_ref().context("host credentials need a machine name")?;
            (ants_proto::host_user(machine), IssuedKind::Host, Permissions::for_host(machine))
        }
    };
    let ttl = request.ttl_seconds.unwrap_or(30 * DAY);
    ensure!((1..=30 * DAY).contains(&ttl), "service credential TTL must be between 1 second and 30 days");
    let prior = previous(conn, id, &request.public_key)?;
    if let Some((record, _, _)) = &prior {
        ensure!(record.kind == kind && record.name == name, "credential key is registered for a different role");
    }
    let account = colony.key(kek, Kind::Bus)?;
    let issued_at = now()?;
    let expires_at = issued_at + ttl;
    let jwt =
        auth::user_jwt_at(&account, &request.public_key, &name, permissions, json!({}), issued_at, Some(expires_at))?;
    let signed = Signed { jwt, expires_at };
    let last_expiry = prior.and_then(|(record, _, _)| record.expires_at).unwrap_or(0).max(expires_at);
    let record = Issued::new(&request.public_key, &name, kind, Some(last_expiry))?;
    save(conn, id, &record, None, &signed, hash.as_ref())?;
    conn.execute(
        "INSERT INTO service_requests VALUES (?1,?2,?3,?4)",
        params![id, request_id, hash.as_ref(), serde_json::to_string(&signed)?],
    )?;
    Ok(signed)
}

#[derive(Debug)]
pub(super) enum Renewal {
    Signed(Signed),
    Refused(String),
}

pub(super) fn renew(
    conn: &mut Connection,
    kek: &Kek,
    id: &str,
    request: &RenewRequest,
    templates: Option<&Path>,
) -> Result<Renewal> {
    let (current, body) = auth::verified_body(&request.current).context("credentials to renew")?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let colony = db::colony(&tx, id)?;
    let now = auth::now()?;
    ensure!(current.iss == colony.bus && current.name == request.name, "credentials name a different account or user");
    ensure!(body["nats"]["type"] == "user", "expected user credentials");
    ensure!(!revoked(&tx, id, &current.sub)?, "credentials are revoked");
    ensure!(current.exp.is_some_and(|expiry| expiry > now), "credentials expired or have no expiry");
    auth::check_signature(&current.sub, &request.signed(), &request.signature)?;
    auth::check_user_key(&request.public_key)?;
    let (record, signed_jwt, _) = previous(&tx, id, &current.sub)?.context("credential key was not registered")?;
    ensure!(signed_jwt == request.current, "expected the registered credentials");
    let source = RenewalSource { colony, record, body };
    match sign_renewal(&tx, kek, id, request, templates, source) {
        Ok(signed) => {
            tx.commit()?;
            Ok(Renewal::Signed(signed))
        }
        Err(error) if error.is::<rusqlite::Error>() => Err(error),
        Err(error) => Ok(Renewal::Refused(error.to_string())),
    }
}

struct RenewalSource {
    colony: db::Colony,
    record: Issued,
    body: serde_json::Value,
}

fn sign_renewal(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    request: &RenewRequest,
    templates: Option<&Path>,
    source: RenewalSource,
) -> Result<Signed> {
    let RenewalSource { colony, record, body } = source;
    colony.require_active()?;
    ensure!(record.key != request.public_key, "renewal requires a fresh user key");
    if record.kind == IssuedKind::Ant && record.template.is_some() {
        ensure!(request.xkey.is_none(), "ant renewals carry no encryption key");
        let jwt = super::manager::renew_ant(conn, kek, id, &colony, record, &request.public_key, templates)?;
        let expires_at = auth::verified(&jwt)?.exp.context("hosted ant credential needs an expiry")?;
        return Ok(Signed { jwt, expires_at });
    }
    ensure!(record.kind == IssuedKind::Human, "expected a human or template-added ant credential");
    let tags = body["nats"]["tags"].as_array().context("credentials have no tags")?;
    let person_id = PersonTag::from_tags(tags.iter().filter_map(|tag| tag.as_str())).context("invalid person tag")?;
    let name: UserId = request.name.parse()?;
    require_member(conn, &colony.bus, &name, person_id)?;
    ensure!(record.xkey.is_none() || request.xkey.is_none(), "the device already has an encryption key");
    let request = Human {
        name,
        person_id,
        public_key: request.public_key.clone(),
        device_id: record.device.context("human credential has no device identifier")?,
        web: record.web,
        admin: record.admin,
        xkey: request.xkey.clone().or(record.xkey),
        label: record.label,
    };
    human(conn, kek, id, &request, Some(&record.key))
}

pub(super) fn require_member(conn: &Connection, bus: &str, name: &UserId, person_id: PersonId) -> Result<()> {
    let members: Option<String> = conn
        .query_row(
            "SELECT members_json FROM directory_cache WHERE bus_pub=?1 AND colony_state='active'",
            [bus],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let members: Vec<ColonyMember> = serde_json::from_str(&members.context("no active directory membership")?)?;
    ensure!(members.iter().any(|m| m.person_id == person_id && &m.name == name), "person is no longer a colony member");
    Ok(())
}
