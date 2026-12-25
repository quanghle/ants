//! Hosted direct enrollments. An admin can authorize a separate terminal key for the same person. A machine
//! requesting an ant must prove its registered host key and carry a live admin's order for that machine and ant.

use ants_daemon::secrets::creds::{Finding, Kind as CredsKind};
use ants_proto::accounts::PersonTag;
use ants_proto::{
    AdminOp, AntIdentity, AssistantOf, DeviceId, EnrollReply, EnrollRequest, Machine, ORDER_CLOCK_SKEW, Permissions,
    Role, UserId, host_user,
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde_json::json;

use super::{
    db,
    envelope::{Kek, Kind},
    issuing, lifecycle,
};
use crate::{
    auth,
    credentials::issued::{Issued, Kind as IssuedKind},
};

pub(super) enum Decision {
    Reply(EnrollReply),
    Retire(Vec<String>),
}

pub(super) enum Proof {
    Host(Machine),
    Admin { key: String, person: ants_proto::accounts::PersonId },
}

/// Check who signed the request before reading JetStream or replying with a refusal.
pub(super) fn prove(conn: &Connection, id: &str, request: &EnrollRequest) -> Result<Proof> {
    let colony = db::colony(conn, id)?;
    auth::check_user_key(&request.public_key)?;
    ensure!((request.sent_at - Utc::now()).abs() <= ORDER_CLOCK_SKEW, "enrollment proof is stale");
    if request.order.is_some() {
        return Ok(Proof::Host(host(conn, id, &colony.bus, request, auth::now()?)?));
    }
    let (admin, person) = admin_terminal(conn, id, &colony.bus, &request.enrollment, &request.ant)?;
    auth::check_signature(&admin.sub, &request.signed(), &request.signature)?;
    Ok(Proof::Admin { key: admin.sub, person })
}

pub(super) fn decide(
    conn: &mut Connection,
    kek: &Kek,
    id: &str,
    request: &EnrollRequest,
    proof: Proof,
    identity: Option<&AntIdentity>,
) -> Result<Decision> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let colony = db::colony(&tx, id)?;
    colony.require_active()?;
    auth::check_not_reserved(&request.ant)?;
    let now = Utc::now();
    let now_seconds = auth::now()?;
    ensure!(request.leaf.is_none() && request.host_creds.is_none(), "enrollment requires a direct connection");

    let machine = match proof {
        Proof::Host(machine) => machine,
        Proof::Admin { key, person } => {
            issuing::require_member(&tx, &colony.bus, &request.ant, person)?;
            ensure!(key != request.public_key, "enrollment requires a new terminal key");
            let jwt = terminal(&tx, kek, id, request, person)?;
            tx.commit()?;
            return Ok(Decision::Reply(approved(request, jwt)));
        }
    };
    let order = request.order.as_ref().context("missing enrollment order")?;
    ensure!(order.on_behalf_of.is_none(), "an admin must authorize the enrollment");
    let target = if let AdminOp::Clone { new, .. } = &order.op { new } else { &order.ant };
    ensure!(*target == request.ant, "order names another ant");
    let order_id = order.id.to_string();
    let hash = issuing::digest(order)?;
    let existing: Option<(String, Vec<u8>)> = tx
        .query_row("SELECT key,hash FROM ant_orders WHERE colony_id=?1 AND order_id=?2", params![id, order_id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    if let Some((_, prior)) = &existing {
        ensure!(prior == hash.as_ref(), "another order already used this identifier");
    }

    let records = issued_keys(&tx, id, &request.ant)?;
    let signed = existing.as_ref().and_then(|(key, _)| records.iter().find(|i| i.key == *key));
    let moving = matches!(order.op, AdminOp::Move { check: false, .. });
    if moving && let Some(original) = signed {
        let at =
            chrono::DateTime::from_timestamp(i64::try_from(original.issued_at)?, 0).context("invalid issue time")?;
        order.verify(&order.subject(), [colony.bus.as_str()], |_| false, at)?;
    } else {
        order.verify(&order.subject(), [colony.bus.as_str()], |_| false, now)?;
        let (_, person) = admin_terminal(&tx, id, &colony.bus, &order.credentials, &order.admin)?;
        issuing::require_member(&tx, &colony.bus, &order.admin, person)?;
    }

    let decision = match &order.op {
        AdminOp::Retire if machine == order.machine => {
            let earlier = root(&records, &request.public_key)?;
            let sent = u64::try_from((order.sent_at + ORDER_CLOCK_SKEW).timestamp())?;
            ensure!(records[earlier].issued_at <= sent, "the key was issued after the retire order");
            Decision::Retire(through(&records, earlier)?)
        }
        AdminOp::Move { to, check: false, .. } => Movement {
            conn: &tx,
            kek,
            id,
            colony: &colony,
            request,
            records: &records,
            identity,
            signed,
            now: now_seconds,
        }
        .decide(&machine, to)?,
        AdminOp::Add { .. } | AdminOp::Clone { .. } if machine == order.machine => {
            let assistant =
                if let AdminOp::Add { assistant_of, .. } = &order.op { assistant_of.as_ref() } else { None };
            ensure!(
                existing.as_ref().is_none_or(|(key, _)| key == &request.public_key),
                "the order already signed a different key"
            );
            for item in records.iter().filter(|item| item.key != request.public_key) {
                ensure!(!live(&tx, id, item, now_seconds)?, "the name already has a live credential");
            }
            sign_order(&tx, kek, id, &colony, request, assistant)?
        }
        _ => bail!("the signer does not serve this order for the requesting machine"),
    };
    if matches!(&decision, Decision::Reply(EnrollReply::Approved { .. })) {
        tx.execute(
            "INSERT OR IGNORE INTO ant_orders VALUES (?1,?2,?3,?4)",
            params![id, order_id, request.public_key, hash.as_ref()],
        )?;
    }
    tx.commit()?;
    Ok(decision)
}

fn live(conn: &Connection, id: &str, item: &Issued, now: u64) -> Result<bool> {
    Ok(!issuing::revoked(conn, id, &item.key)? && item.expires_at.is_none_or(|expiry| expiry > now))
}

/// A direct move signs at the destination after release, then revokes source keys after adoption.
struct Movement<'a> {
    conn: &'a Connection,
    kek: &'a Kek,
    id: &'a str,
    colony: &'a db::Colony,
    request: &'a EnrollRequest,
    records: &'a [Issued],
    identity: Option<&'a AntIdentity>,
    signed: Option<&'a Issued>,
    now: u64,
}

impl Movement<'_> {
    fn decide(self, machine: &Machine, to: &Machine) -> Result<Decision> {
        let Self { conn, kek, id, colony, request, records, identity, signed, now } = self;
        let order = request.order.as_ref().context("missing move order")?;
        let decision = {
            let expected = identity.and_then(|record| record.target_of(order.id));
            if machine == &order.machine {
                let signed = signed.context("the destination has no key on this order")?;
                let first = root(records, &signed.key)?;
                ensure!(root(records, &request.public_key)? < first, "the source key was not issued before the move");
                let keys = through(records, first.checked_sub(1).context("the move has no source credentials")?)?;
                if !identity.is_some_and(|record| record.arrived_on(order.id)) {
                    for item in records.iter().filter(|item| keys.contains(&item.key)) {
                        ensure!(!live(conn, id, item, now)?, "the ant has not arrived on the destination");
                    }
                }
                Decision::Retire(keys)
            } else {
                ensure!(machine == to, "order names a different destination");
                if let Some(previous) = signed {
                    ensure!(previous.key == request.public_key, "the order already signed a different key");
                    if expected.is_none() && identity.is_some() || issuing::revoked(conn, id, &previous.key)? {
                        Decision::Retire(vec![previous.key.clone()])
                    } else {
                        ensure!(expected == Some(to), "the source has not released the ant");
                        let (_, jwt, _) =
                            issuing::previous(conn, id, &previous.key)?.context("missing destination key")?;
                        Decision::Reply(approved(request, jwt))
                    }
                } else {
                    ensure!(expected == Some(to), "the source has not released the ant");
                    let mut assistant = None;
                    let mut present = false;
                    for item in records {
                        if live(conn, id, item, now)? {
                            ensure!(
                                matches!(item.kind, IssuedKind::Ant | IssuedKind::Assistant),
                                "the name belongs to a non-ant credential"
                            );
                            present = true;
                            assistant = assistant.or(item.assistant_of.as_ref());
                        }
                    }
                    ensure!(present, "the source has no live ant key");
                    sign_order(conn, kek, id, colony, request, assistant)?
                }
            }
        };
        Ok(decision)
    }
}

fn host(conn: &Connection, id: &str, bus: &str, request: &EnrollRequest, now: u64) -> Result<Machine> {
    let host = auth::verified(&request.enrollment)?;
    ensure!(host.iss == bus && host.exp.is_none_or(|end| end > now), "host credentials are foreign or expired");
    ensure!(!issuing::revoked(conn, id, &host.sub)?, "host credentials are revoked");
    let CredsKind::Host { machine } = Finding::from_jwt(&request.enrollment)?.kind else {
        bail!("expected the machine's host credentials");
    };
    let (issued, _, _) = issuing::previous(conn, id, &host.sub)?.context("unregistered host key")?;
    ensure!(issued.kind == IssuedKind::Host && issued.name == host_user(&machine), "unregistered host key");
    auth::check_signature(&host.sub, &request.signed(), &request.signature)?;
    Ok(machine)
}

fn sign_order(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    colony: &db::Colony,
    request: &EnrollRequest,
    assistant: Option<&UserId>,
) -> Result<Decision> {
    let order = request.order.as_ref().context("missing enrollment order")?;
    ensure!(assistant.is_none_or(|human| human == &order.admin), "an assistant requires its own human's approval");
    let mut record = Issued::new(
        &request.public_key,
        request.ant.as_str(),
        if assistant.is_some() { IssuedKind::Assistant } else { IssuedKind::Ant },
        None,
    )?;
    record.order = Some(order.id);
    record.assistant_of = assistant.cloned();
    let jwt = ant(conn, kek, id, colony, record)?;
    Ok(Decision::Reply(approved(request, jwt)))
}

/// Registry rows are in insertion order. A renewed key belongs to its original ant, even after another add.
fn root(records: &[Issued], key: &str) -> Result<usize> {
    let mut end = records.len();
    let mut key = key;
    loop {
        let index = records[..end]
            .iter()
            .position(|r| r.key == key && matches!(r.kind, IssuedKind::Ant | IssuedKind::Assistant))
            .with_context(|| format!("the colony has no original ant key for {key}"))?;
        let Some(parent) = records[index].renewed_from.as_deref() else { return Ok(index) };
        key = parent;
        end = index;
    }
}

fn through(records: &[Issued], before: usize) -> Result<Vec<String>> {
    records
        .iter()
        .filter(|i| matches!(i.kind, IssuedKind::Ant | IssuedKind::Assistant))
        .filter_map(|item| match root(records, &item.key) {
            Ok(index) if index <= before => Some(Ok(item.key.clone())),
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        })
        .collect()
}

fn terminal(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    request: &EnrollRequest,
    person: ants_proto::accounts::PersonId,
) -> Result<String> {
    let signed_before = issuing::previous(conn, id, &request.public_key)?;
    let mut human = issuing::Human {
        name: request.ant.clone(),
        person_id: person,
        public_key: request.public_key.clone(),
        device_id: DeviceId::generate(),
        web: false,
        admin: true,
        xkey: None,
        label: None,
    };
    if let Some((previous, _, _)) = signed_before {
        human.device_id = previous.device.context("key is already registered")?;
    }
    Ok(issuing::human(conn, kek, id, &human, None)?.jwt)
}

fn admin_terminal(
    conn: &Connection,
    id: &str,
    bus: &str,
    jwt: &str,
    name: &UserId,
) -> Result<(auth::Claims, ants_proto::accounts::PersonId)> {
    let (claims, value) = auth::verified_body(jwt)?;
    ensure!(
        claims.name == name.as_str()
            && claims.iss == bus
            && claims.exp.is_some_and(|end| end > auth::now().unwrap_or(u64::MAX)),
        "expected an active admin of this colony"
    );
    let (issued, signed, _) = issuing::previous(conn, id, &claims.sub)?.context("unregistered admin key")?;
    ensure!(
        issued.admin && !issued.web && signed == jwt && !issuing::revoked(conn, id, &claims.sub)?,
        "expected an active admin terminal"
    );
    let tags = value["nats"]["tags"].as_array().context("missing credential tags")?;
    let person = PersonTag::from_tags(tags.iter().filter_map(|tag| tag.as_str())).context("invalid person tag")?;
    Ok((claims, person))
}

fn issued_keys(conn: &Connection, id: &str, name: &UserId) -> Result<Vec<Issued>> {
    let mut stmt = conn.prepare(
        "SELECT record FROM issued
         WHERE colony_id=?1 AND json_extract(record,'$.name')=?2
         ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![id, name.as_str()], |row| row.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

pub(super) fn ant(conn: &Connection, kek: &Kek, id: &str, colony: &db::Colony, issued: Issued) -> Result<String> {
    let name: UserId = issued.name.parse()?;
    let hash = issuing::digest(&(
        issued.kind,
        &issued.assistant_of,
        &issued.template,
        &issued.added_by,
        issued.order,
        &issued.renewed_from,
        &name,
    ))?;
    ensure!(!issuing::revoked(conn, id, &issued.key)?, "the requested key is revoked");
    if let Some((_, jwt, seen)) = issuing::previous(conn, id, &issued.key)? {
        ensure!(seen == hash.as_ref(), "the key was issued for another request");
        return Ok(jwt);
    }
    let (permissions, tags) = match &issued.assistant_of {
        Some(human) => (Permissions::for_assistant(&name, human), vec![AssistantOf::tag(human)]),
        None => (Permissions::for_user(&name, Role::Ant), Vec::new()),
    };
    let person = if let Some(human) = &issued.assistant_of {
        conn.query_row(
            "SELECT person_id FROM issued WHERE colony_id=?1 AND json_extract(record,'$.kind')='human'
             AND json_extract(record,'$.name')=?2 AND person_id IS NOT NULL AND key NOT IN
             (SELECT key FROM revoked WHERE colony_id=?1) ORDER BY rowid DESC LIMIT 1",
            params![id, human.as_str()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|id| id.parse().map_err(|error| anyhow::anyhow!("invalid assistant person identifier: {error}")))
        .transpose()?
    } else {
        None
    };
    let jwt = auth::user_jwt(
        &colony.key(kek, Kind::Bus)?,
        &issued.key,
        &issued.name,
        permissions,
        json!({"tags": tags}),
        issued.expires_at,
    )?;
    // Registry expiry follows the JWT. The response wrapper has an expiry field for callers that require it.
    let result = issuing::Signed { jwt, expires_at: issued.expires_at.unwrap_or_default() };
    issuing::save(conn, id, &issued, person, &result, hash.as_ref())?;
    Ok(result.jwt)
}

fn approved(request: &EnrollRequest, jwt: String) -> EnrollReply {
    EnrollReply::Approved {
        ant: request.ant.clone(),
        public_key: request.public_key.clone(),
        jwt,
        leaf_jwt: None,
        host_jwt: None,
    }
}

pub(super) fn retired(request: &EnrollRequest, revoked: Vec<String>, push_error: Option<String>) -> EnrollReply {
    EnrollReply::Retired {
        ant: request.ant.clone(),
        public_key: request.public_key.clone(),
        revoked,
        push_error,
        leaf_jwt: None,
        leaf_error: None,
    }
}

pub(super) const fn revocations(keys: Vec<String>) -> lifecycle::Revoke {
    lifecycle::Revoke { keys, person_id: None, request_id: None }
}
