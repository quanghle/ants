//! Revocations and export material are prepared inside the signer's database transactions.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::accounts::PersonId;
use ants_proto::{UserId, device_entry_key};
use anyhow::{Context as _, Result, ensure};
use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD};
use nkeys::XKey;
use ring::{agreement, rand::SystemRandom};
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::{
    db,
    envelope::{self, Kek, Kind},
};
use crate::{
    auth,
    credentials::{
        issued::{Issued, Kind as IssuedKind},
        revoke::Revoked,
    },
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Revoke {
    #[serde(default)]
    pub(super) keys: Vec<String>,
    pub(super) person_id: Option<PersonId>,
    pub(super) request_id: Option<ants_proto::Uuid>,
}

pub(super) struct Revocations {
    pub(super) bus: String,
    pub(super) revoked: Vec<Revoked>,
    pub(super) offboard: BTreeSet<UserId>,
    pub(super) assistants: BTreeSet<UserId>,
    pub(super) device_entries: BTreeMap<String, BTreeSet<String>>,
}

pub(super) fn revoke(conn: &mut Connection, id: &str, request: Revoke) -> Result<Revocations> {
    ensure!(request.person_id.is_some() == request.keys.is_empty(), "give a person ID or a list of device keys");
    request.keys.iter().try_for_each(|key| auth::check_user_key(key))?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let colony = db::colony(&tx, id)?;
    colony.require_live()?;
    let now = auth::now()?;
    let mut devices = BTreeMap::new();
    let offboard = if let Some(person) = request.person_id {
        offboard_person(&tx, id, now, person, &request, false, &mut devices)?
    } else {
        for key in request.keys {
            revoke_key(&tx, id, now, &key, &mut devices)?;
        }
        BTreeSet::new()
    };
    let assistants = request.person_id.map(|person| assistants(&tx, id, now, person)).transpose()?.unwrap_or_default();
    // The operator receives live revocations. Local tombstones keep retired keys from being issued again.
    let revoked = revoked(&tx, id, now)?;
    tx.commit()?;
    Ok(Revocations { bus: colony.bus, revoked, offboard, assistants, device_entries: devices })
}

pub(super) fn revoke_person(
    conn: &mut Connection,
    person: PersonId,
    request_id: ants_proto::Uuid,
) -> Result<BTreeMap<String, Revocations>> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let previous: Option<String> = tx
        .query_row("SELECT request_id FROM global_person_revocations WHERE person_id=?1", [person.to_string()], |row| {
            row.get(0)
        })
        .optional()?;
    if let Some(previous) = previous {
        ensure!(previous == request_id.to_string(), "person revocation request identifier differs");
    } else {
        tx.execute(
            "INSERT INTO global_person_revocations VALUES (?1,?2)",
            params![person.to_string(), request_id.to_string()],
        )?;
    }
    let mut statement = tx.prepare("SELECT DISTINCT colony_id FROM issued WHERE person_id=?1 ORDER BY colony_id")?;
    let colonies =
        statement.query_map([person.to_string()], |row| row.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
    drop(statement);
    let mut results = BTreeMap::new();
    for id in colonies {
        let revocations = person_revocations(&tx, &id, person, request_id)?;
        results.insert(id, revocations);
    }
    tx.commit()?;
    Ok(results)
}

pub(super) fn refresh_person(
    conn: &mut Connection,
    id: &str,
    person: PersonId,
    request_id: ants_proto::Uuid,
) -> Result<Revocations> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let revocations = person_revocations(&tx, id, person, request_id)?;
    tx.commit()?;
    Ok(revocations)
}

fn person_revocations(
    conn: &Connection,
    id: &str,
    person: PersonId,
    request_id: ants_proto::Uuid,
) -> Result<Revocations> {
    let now = auth::now()?;
    let request = Revoke { keys: Vec::new(), person_id: Some(person), request_id: Some(request_id) };
    let mut devices = BTreeMap::new();
    let offboard = offboard_person(conn, id, now, person, &request, true, &mut devices)?;
    let colony = db::colony(conn, id)?;
    let names = person_names(conn, id, person)?;
    let assistants = assistants(conn, id, now, person)?;
    let mut selected = Vec::new();
    for entry in revoked(conn, id, now)? {
        let (record, _, _) = super::issuing::previous(conn, id, &entry.key)?.context("missing revoked key")?;
        if belongs(conn, id, &record, person, &names)? {
            selected.push(entry);
        }
    }
    Ok(Revocations { bus: colony.bus, revoked: selected, offboard, assistants, device_entries: devices })
}

fn revoke_key(
    conn: &Connection,
    id: &str,
    now: u64,
    key: &str,
    devices: &mut BTreeMap<String, BTreeSet<String>>,
) -> Result<()> {
    let Some((record, _, _)) = super::issuing::previous(conn, id, key)? else { return Ok(()) };
    if let Some(device) = record.device.filter(|_| record.kind == IssuedKind::Human) {
        let mut statement = conn.prepare(
            "SELECT record FROM issued WHERE colony_id=?1 AND json_extract(record,'$.kind')='human'
                AND json_extract(record,'$.name')=?2 AND json_extract(record,'$.device')=?3",
        )?;
        let records =
            statement.query_map(params![id, record.name, device.to_string()], |row| row.get::<_, String>(0))?;
        for record in records {
            let record: Issued = serde_json::from_str(&record?)?;
            add_revocation(conn, id, &record.key, now, record.expires_at)?;
            mark_device(devices, &record)?;
        }
    } else {
        add_revocation(conn, id, key, now, record.expires_at)?;
    }
    Ok(())
}

fn mark_device(devices: &mut BTreeMap<String, BTreeSet<String>>, record: &Issued) -> Result<()> {
    if let Some(device) = record.device.filter(|_| record.kind == IssuedKind::Human) {
        let entry = device_entry_key(&record.name.parse()?, &device);
        devices.entry(entry).or_default().insert(record.key.clone());
    }
    Ok(())
}

/// The assistant's owner is recorded on new keys. Older rows have only `assistant_of`: use the last human key
/// issued before that assistant for the name, never a later membership that reused it.
fn belongs(conn: &Connection, id: &str, record: &Issued, person: PersonId, names: &BTreeSet<UserId>) -> Result<bool> {
    let (owner, rowid): (Option<String>, i64) = conn.query_row(
        "SELECT person_id,rowid FROM issued WHERE colony_id=?1 AND key=?2",
        params![id, record.key],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if record.kind != IssuedKind::Assistant {
        return Ok(owner.as_deref() == Some(person.to_string().as_str()));
    }
    if let Some(owner) = owner {
        return Ok(owner == person.to_string());
    }
    let Some(name) = &record.assistant_of else { return Ok(false) };
    let prior: Option<String> = conn
        .query_row(
            "SELECT person_id FROM issued WHERE colony_id=?1 AND json_extract(record,'$.kind')='human'
             AND json_extract(record,'$.name')=?2 AND person_id IS NOT NULL AND rowid<?3 ORDER BY rowid DESC LIMIT 1",
            params![id, name.as_str(), rowid],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(owner) = prior {
        return Ok(owner == person.to_string());
    }
    Ok(names.contains(name))
}

fn person_names(conn: &Connection, id: &str, person: PersonId) -> Result<BTreeSet<UserId>> {
    let mut statement = conn.prepare(
        "SELECT DISTINCT json_extract(record,'$.name') FROM issued WHERE colony_id=?1 AND person_id=?2
         AND json_extract(record,'$.kind')='human'",
    )?;
    statement
        .query_map(params![id, person.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| Ok(row?.parse()?))
        .collect()
}

fn assistants(conn: &Connection, id: &str, now: u64, person: PersonId) -> Result<BTreeSet<UserId>> {
    let names = person_names(conn, id, person)?;
    let mut statement = conn.prepare(
        "SELECT i.record FROM issued i JOIN revoked v ON v.colony_id=i.colony_id AND v.key=i.key
         WHERE i.colony_id=?1 AND json_extract(i.record,'$.kind')='assistant'",
    )?;
    let rows = statement.query_map([id], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
    drop(statement);
    let mut candidates = BTreeSet::<UserId>::new();
    for row in rows {
        let record: Issued = serde_json::from_str(&row)?;
        if belongs(conn, id, &record, person, &names)? {
            candidates.insert(record.name.parse()?);
        }
    }
    for name in candidates.clone() {
        let live: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM issued i WHERE i.colony_id=?1 AND json_extract(i.record,'$.name')=?2
             AND NOT EXISTS (SELECT 1 FROM revoked v WHERE v.colony_id=i.colony_id AND v.key=i.key)
             AND (json_extract(i.record,'$.expires_at') IS NULL OR json_extract(i.record,'$.expires_at')>?3))",
            params![id, name.as_str(), i64::try_from(now)?],
            |row| row.get(0),
        )?;
        if live {
            candidates.remove(&name);
        }
    }
    Ok(candidates)
}

fn offboard_person(
    conn: &Connection,
    id: &str,
    now: u64,
    person: PersonId,
    request: &Revoke,
    global: bool,
    devices: &mut BTreeMap<String, BTreeSet<String>>,
) -> Result<BTreeSet<UserId>> {
    let request_id = request.request_id.context("person revocation needs a request identifier")?.to_string();
    let receipt = if global { format!("global:{request_id}") } else { request_id };
    let hash = super::issuing::digest(request)?;
    let saved = conn
        .query_row(
            "SELECT request_hash,names FROM offboards WHERE colony_id=?1 AND request_id=?2",
            params![id, receipt],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let mut names = BTreeSet::new();
    if let Some((previous, recorded)) = &saved {
        ensure!(*previous == hash.as_ref(), "revocation request identifier reused with different fields");
        names = serde_json::from_str(recorded)?;
    }
    let original = names.clone();
    let known_names = person_names(conn, id, person)?;
    let mut statement = conn.prepare(
        "SELECT i.record,v.key IS NOT NULL FROM issued i
         LEFT JOIN revoked v ON i.colony_id=v.colony_id AND i.key=v.key
         WHERE i.colony_id=?1 AND (i.person_id=?2 OR json_extract(i.record,'$.kind')='assistant') ORDER BY i.rowid",
    )?;
    let records = statement
        .query_map(params![id, person.to_string()], |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)))?;
    for record in records {
        let (record, revoked) = record?;
        let record: Issued = serde_json::from_str(&record)?;
        if record.kind == IssuedKind::Assistant {
            let Some(name) = &record.assistant_of else { continue };
            if saved.is_some() && !global && !names.contains(name) {
                continue;
            }
            if !belongs(conn, id, &record, person, &known_names)? {
                continue;
            }
            if saved.is_none() || global || !revoked {
                if !revoked {
                    add_revocation(conn, id, &record.key, now, record.expires_at)?;
                }
                if saved.is_none() || global {
                    names.insert(name.clone());
                }
            }
            continue;
        }
        if record.kind != IssuedKind::Human || !belongs(conn, id, &record, person, &known_names)? {
            continue;
        }
        if saved.is_none() {
            names.insert(record.name.parse()?);
            add_revocation(conn, id, &record.key, now, record.expires_at)?;
        } else if !revoked {
            // A retried offboard is only for the earlier membership. A fresh issuance may follow a rejoin.
            if global {
                add_revocation(conn, id, &record.key, now, record.expires_at)?;
                names.insert(record.name.parse()?);
            } else {
                names.remove(&record.name.parse()?);
            }
            if global {
                mark_device(devices, &record)?;
            }
            continue;
        }
        mark_device(devices, &record)?;
    }
    // A name reused by another person belongs to that new membership, not to the old person's cleanup.
    for name in names.clone() {
        let latest: Option<String> = conn
            .query_row(
                "SELECT i.person_id FROM issued i WHERE i.colony_id=?1 AND json_extract(i.record,'$.kind')='human'
                 AND json_extract(i.record,'$.name')=?2 AND i.person_id IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM revoked v WHERE v.colony_id=i.colony_id AND v.key=i.key)
                 ORDER BY i.rowid DESC LIMIT 1",
                params![id, name.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if latest.is_some_and(|owner| owner != person.to_string()) {
            names.remove(&name);
        }
    }
    if saved.is_none() {
        conn.execute(
            "INSERT INTO offboards VALUES (?1,?2,?3,?4)",
            params![id, receipt, hash.as_ref(), serde_json::to_string(&names)?],
        )?;
    } else if names != original {
        conn.execute(
            "UPDATE offboards SET names=?3 WHERE colony_id=?1 AND request_id=?2",
            params![id, receipt, serde_json::to_string(&names)?],
        )?;
    }
    Ok(names)
}

fn add_revocation(conn: &Connection, id: &str, key: &str, now: u64, expires_at: Option<u64>) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO revoked VALUES (?1,?2,?3,?4)",
        params![id, key, i64::try_from(now)?, expires_at.map(i64::try_from).transpose()?],
    )?;
    Ok(())
}

fn revoked(conn: &Connection, id: &str, now: u64) -> Result<Vec<Revoked>> {
    let mut statement = conn.prepare(
        "SELECT v.key,v.revoked_at,v.expires_at,json_extract(i.record,'$.name')
         FROM revoked v JOIN issued i ON i.colony_id=v.colony_id AND i.key=v.key
         WHERE v.colony_id=?1 AND (v.expires_at IS NULL OR v.expires_at>?2) ORDER BY v.revoked_at,v.key",
    )?;
    let rows = statement.query_map(params![id, i64::try_from(now)?], |row| {
        Ok((row.get(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?, row.get(3)?))
    })?;
    rows.map(|row| {
        let (key, revoked_at, expires_at, name) = row?;
        Ok(Revoked {
            key,
            revoked_at: revoked_at.try_into()?,
            expires_at: expires_at.map(u64::try_from).transpose()?,
            name,
        })
    })
    .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Export {
    recipient_xkey: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Sealed {
    sender_xkey: String,
    sealed_bundle: String,
    confirm_challenge: String,
}

#[derive(Serialize)]
struct Bundle<'a> {
    #[serde(rename = "account.nk")]
    bus: &'a str,
    #[serde(rename = "store.nk")]
    store: &'a str,
    #[serde(rename = "issued.jsonl")]
    issued: &'a str,
    #[serde(rename = "revoked.json")]
    revoked: &'a str,
    confirm_challenge: &'a str,
}

pub(super) fn export(conn: &Connection, kek: &Kek, id: &str, request: Export) -> Result<Sealed> {
    let colony = db::colony(conn, id)?;
    colony.require_draining()?;
    let recipient = recipient(&request.recipient_xkey)?;
    if let Some(prior) = conn
        .query_row(
            "SELECT response FROM exports WHERE colony_id=?1 AND recipient=?2",
            params![id, request.recipient_xkey],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        return Ok(serde_json::from_str(&prior)?);
    }
    let sender = XKey::new();
    let bus = Zeroizing::new(auth::seed(&colony.key(kek, Kind::Bus)?)?);
    let store = Zeroizing::new(auth::seed(&colony.key(kek, Kind::Store)?)?);
    let mut issued = String::new();
    let mut statement = conn.prepare("SELECT record FROM issued WHERE colony_id=?1 ORDER BY rowid")?;
    let mut rows = statement.query([id])?;
    while let Some(row) = rows.next()? {
        issued.push_str(&row.get::<_, String>(0)?);
        issued.push('\n');
    }
    let revoked = serde_json::to_string(&revoked(conn, id, auth::now()?)?)?;
    let challenge = BASE64URL_NOPAD.encode(&envelope::random::<32>()?);
    let bundle = Bundle { bus: &bus, store: &store, issued: &issued, revoked: &revoked, confirm_challenge: &challenge };
    // Allow the largest JSON escape expansion, so a reallocation never frees a buffer holding plaintext seeds.
    let mut plain = Zeroizing::new(Vec::with_capacity(512 + 6 * (issued.len() + revoked.len())));
    serde_json::to_writer(&mut *plain, &bundle)?;
    let sealed = Sealed {
        sender_xkey: sender.public_key(),
        sealed_bundle: BASE64URL_NOPAD.encode(&sender.seal(&plain, &recipient)?),
        confirm_challenge: challenge,
    };
    conn.execute(
        "INSERT INTO exports VALUES (?1,?2,?3)",
        params![id, request.recipient_xkey, serde_json::to_string(&sealed)?],
    )?;
    Ok(sealed)
}

/// The NKey box checks its prefix and checksum. Check the X25519 input's contributory behavior as well.
fn recipient(encoded: &str) -> Result<XKey> {
    let key = XKey::from_public_key(encoded)?;
    let decoded = BASE32_NOPAD.decode(encoded.as_bytes())?;
    let point = agreement::UnparsedPublicKey::new(&agreement::X25519, &decoded[1..33]);
    let local = agreement::EphemeralPrivateKey::generate(&agreement::X25519, &SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("generating export key"))?;
    agreement::agree_ephemeral(local, &point, |_| ())
        .map_err(|_| anyhow::anyhow!("invalid X25519 recipient public key"))?;
    Ok(key)
}
