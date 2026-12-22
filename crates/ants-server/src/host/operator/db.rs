//! `operator.db`: the colonies the operator holds the accounts of, their revocations, and the accounts whose
//! deletion waits for the operator's root key. SQLite in WAL mode with full syncs, so what a request answered was
//! kept; every call runs on a blocking thread, as the runtime is one thread.

use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result, anyhow};
use rusqlite::{Connection, OptionalExtension as _, params};
use serde_json::Value;

use super::accounts::{Revocations, Revoked, Spec};
use super::config::TierName;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS colonies (
    bus_pub    TEXT PRIMARY KEY,
    store_pub  TEXT NOT NULL UNIQUE,
    tier       TEXT NOT NULL CHECK (tier IN ('personal', 'team')),
    spec       TEXT NOT NULL,
    state      TEXT NOT NULL CHECK (state IN ('active', 'deleting')),
    iat        INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS revocations (
    bus_pub    TEXT NOT NULL REFERENCES colonies (bus_pub) ON DELETE CASCADE,
    account    TEXT NOT NULL CHECK (account IN ('bus', 'store')),
    key        TEXT NOT NULL,
    revoked_at INTEGER NOT NULL,
    expires_at INTEGER,
    PRIMARY KEY (bus_pub, account, key)
);
CREATE TABLE IF NOT EXISTS pending_root_delete (
    bus_pub   TEXT PRIMARY KEY,
    store_pub TEXT NOT NULL,
    queued_at INTEGER NOT NULL
);
";

/// Whether a colony's accounts are served or being deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Active,
    /// A deletion started: retrying it finishes it, and nothing else changes the colony.
    Deleting,
}

/// A colony the operator holds the accounts of.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Colony {
    pub(crate) spec: Spec,
    pub(crate) tier: TierName,
    pub(crate) state: State,
    /// The issue time of the accounts' latest JWTs: each JWT after it is issued later, as a server keeps only the
    /// newest of an account's.
    pub(crate) iat: u64,
}

/// A deleted account whose claim waits to be deleted with the operator's root key.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct PendingRootDelete {
    pub(crate) bus: String,
    pub(crate) store: String,
    pub(crate) queued_at: u64,
}

#[derive(Clone)]
pub(crate) struct Db(Arc<Mutex<Connection>>);

impl Db {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        Self::open_with_schema(path, SCHEMA)
    }

    pub(crate) fn open_with_schema(path: &Path, schema: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        #[cfg(unix)]
        std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute_batch(schema)?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    /// Run `f` on a blocking thread with the connection.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = db.lock().map_err(|_| anyhow!("the database was left locked by a failed request"))?;
            f(&mut conn)
        })
        .await
        .context("the database task failed")?
    }
}

/// `value` as SQLite stores it: its integers are signed.
fn int(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn tier_of(name: &str) -> Result<TierName> {
    TierName::parse(name).with_context(|| format!("unknown tier {name} in the database"))
}

pub(crate) fn colony(conn: &Connection, bus: &str) -> Result<Option<Colony>> {
    let row = conn
        .query_row("SELECT spec, tier, state, iat FROM colonies WHERE bus_pub = ?1", [bus], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
        })
        .optional()?;
    row.map(|(spec, tier, state, iat)| {
        let spec: Value = serde_json::from_str(&spec)?;
        let spec = Spec::parse(&spec).map_err(|e| anyhow!("the spec of {bus} in the database: {e}"))?;
        let state = if state == "deleting" { State::Deleting } else { State::Active };
        Ok(Colony { spec, tier: tier_of(&tier)?, state, iat: u64::try_from(iat)? })
    })
    .transpose()
}

/// Whether either key already serves the opposite role or awaits offline deletion.
pub(crate) fn reserved(conn: &Connection, bus: &str, store: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM colonies WHERE store_pub = ?1 OR bus_pub = ?2
         UNION ALL SELECT 1 FROM pending_root_delete WHERE bus_pub IN (?1, ?2) OR store_pub IN (?1, ?2))",
        [bus, store],
        |row| row.get(0),
    )?)
}

/// Replace individual revocations inside the deletion transaction so a full account still fits the JWT cap.
pub(crate) fn revoke_all(conn: &Connection, bus: &str, now: u64) -> Result<()> {
    for account in ["bus", "store"] {
        let at: i64 = conn.query_row(
            "SELECT max(?3, coalesce(max(revoked_at), 0)) FROM revocations WHERE bus_pub = ?1 AND account = ?2",
            params![bus, account, int(now)],
            |row| row.get(0),
        )?;
        conn.execute("DELETE FROM revocations WHERE bus_pub = ?1 AND account = ?2", [bus, account])?;
        conn.execute(
            "INSERT INTO revocations(bus_pub, account, key, revoked_at) VALUES (?1, ?2, '*', ?3)",
            params![bus, account, at],
        )?;
    }
    Ok(())
}

/// The colony whose store account is `store`, if any.
pub(crate) fn bus_of_store(conn: &Connection, store: &str) -> Result<Option<String>> {
    Ok(conn.query_row("SELECT bus_pub FROM colonies WHERE store_pub = ?1", [store], |row| row.get(0)).optional()?)
}

pub(crate) fn put_colony(conn: &Connection, colony: &Colony, now: u64) -> Result<()> {
    let spec = serde_json::to_string(&colony.spec.to_value())?;
    let state = if colony.state == State::Deleting { "deleting" } else { "active" };
    conn.execute(
        "INSERT INTO colonies (bus_pub, store_pub, tier, spec, state, iat, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT (bus_pub) DO UPDATE SET tier = ?3, spec = ?4, state = ?5, iat = max(iat, ?6)",
        params![colony.spec.bus, colony.spec.store, colony.tier.as_str(), spec, state, int(colony.iat), int(now)],
    )?;
    Ok(())
}

pub(crate) fn set_state(conn: &Connection, bus: &str, state: State) -> Result<()> {
    let state = if state == State::Deleting { "deleting" } else { "active" };
    conn.execute("UPDATE colonies SET state = ?2 WHERE bus_pub = ?1", params![bus, state])?;
    Ok(())
}

/// The colonies served, all of them.
pub(crate) fn active(conn: &Connection) -> Result<Vec<Colony>> {
    let mut statement = conn.prepare("SELECT bus_pub FROM colonies WHERE state = 'active' ORDER BY bus_pub")?;
    let buses = statement.query_map([], |row| row.get::<_, String>(0))?.collect::<Result<Vec<_>, _>>()?;
    buses.iter().filter_map(|bus| colony(conn, bus).transpose()).collect()
}

/// The issue time for the next JWTs of `bus`: the later of `now` and the one after the last, kept.
pub(crate) fn next_iat(conn: &Connection, bus: &str, now: u64) -> Result<u64> {
    let last: i64 = conn.query_row("SELECT iat FROM colonies WHERE bus_pub = ?1", [bus], |row| row.get(0))?;
    let iat = now.max(u64::try_from(last)? + 1);
    conn.execute("UPDATE colonies SET iat = ?2 WHERE bus_pub = ?1", params![bus, int(iat)])?;
    Ok(iat)
}

/// Record `revoked` for the `account` (`bus` or `store`) of `bus`, the later time of a key it already has winning, and
/// drop those expired by `now`.
pub(crate) fn merge_revocations(
    conn: &Connection,
    bus: &str,
    account: &str,
    revoked: &[Revoked],
    now: u64,
) -> Result<()> {
    for r in revoked {
        conn.execute(
            "INSERT INTO revocations (bus_pub, account, key, revoked_at, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (bus_pub, account, key) DO UPDATE SET
                 revoked_at = max(revoked_at, ?4),
                 expires_at = CASE WHEN expires_at IS NULL OR ?5 IS NULL THEN NULL ELSE max(expires_at, ?5) END",
            params![bus, account, r.key, int(r.revoked_at), r.expires_at.map(int)],
        )?;
    }
    prune_revocations(conn, now)
}

/// Drop the revocations whose credentials have all expired by `now`.
pub(crate) fn prune_revocations(conn: &Connection, now: u64) -> Result<()> {
    conn.execute("DELETE FROM revocations WHERE expires_at IS NOT NULL AND expires_at <= ?1", [int(now)])?;
    Ok(())
}

pub(crate) fn revocations(conn: &Connection, bus: &str) -> Result<Revocations> {
    let mut statement = conn.prepare("SELECT account, key, revoked_at FROM revocations WHERE bus_pub = ?1")?;
    let rows = statement
        .query_map([bus], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)))?;
    let mut all = Revocations::default();
    for row in rows {
        let (account, key, at) = row?;
        let map = if account == "bus" { &mut all.bus } else { &mut all.store };
        map.insert(key, u64::try_from(at)?);
    }
    Ok(all)
}

/// Remove the colony `bus` and its revocations.
pub(crate) fn delete_colony(conn: &Connection, bus: &str) -> Result<()> {
    conn.execute("DELETE FROM revocations WHERE bus_pub = ?1", [bus])?;
    conn.execute("DELETE FROM colonies WHERE bus_pub = ?1", [bus])?;
    Ok(())
}

pub(crate) fn queue_root_delete(conn: &Connection, bus: &str, store: &str, now: u64) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO pending_root_delete (bus_pub, store_pub, queued_at) VALUES (?1, ?2, ?3)",
        params![bus, store, int(now)],
    )?;
    Ok(())
}

pub(crate) fn pending_root_deletes(conn: &Connection) -> Result<Vec<PendingRootDelete>> {
    let mut statement =
        conn.prepare("SELECT bus_pub, store_pub, queued_at FROM pending_root_delete ORDER BY queued_at, bus_pub")?;
    let rows = statement.query_map([], |row| {
        Ok(PendingRootDelete { bus: row.get(0)?, store: row.get(1)?, queued_at: row.get::<_, i64>(2)?.unsigned_abs() })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use ants_test_support::{remove_scratch, scratch_dir};
    use nkeys::KeyPair;

    use super::*;
    use crate::auth;

    fn colony_with_keys(name: &str) -> Colony {
        let dir = scratch_dir(name);
        auth::init_shared(&dir).unwrap();
        let spec = Spec::parse(&auth::host_spec(&dir).unwrap()).unwrap();
        remove_scratch(&dir);
        Colony { spec, tier: TierName::Team, state: State::Active, iat: 10 }
    }

    fn revoked(key: &str, at: u64, expires_at: Option<u64>) -> Revoked {
        Revoked { key: key.to_owned(), revoked_at: at, expires_at }
    }

    #[tokio::test]
    async fn a_colony_its_revocations_and_its_deletion_are_kept() {
        let dir = scratch_dir("operator-db");
        let db = Db::open(&dir.join("operator.db")).unwrap();
        let colony = colony_with_keys("operator-db-colony");
        let bus = colony.spec.bus.clone();
        let user = KeyPair::new_user().public_key();
        let (expected, key) = (colony.clone(), user.clone());
        db.run(move |conn| {
            assert!(super::colony(conn, &expected.spec.bus)?.is_none());
            put_colony(conn, &expected, 5)?;
            assert_eq!(super::colony(conn, &expected.spec.bus)?, Some(expected.clone()));
            assert_eq!(bus_of_store(conn, &expected.spec.store)?, Some(expected.spec.bus.clone()));
            assert_eq!(next_iat(conn, &expected.spec.bus, 3)?, 11);
            assert_eq!(next_iat(conn, &expected.spec.bus, 50)?, 50);

            put_colony(conn, &expected, 6)?;
            assert_eq!(next_iat(conn, &expected.spec.bus, 3)?, 51);

            merge_revocations(conn, &expected.spec.bus, "bus", &[revoked(&key, 100, Some(500))], 200)?;
            merge_revocations(
                conn,
                &expected.spec.bus,
                "bus",
                &[revoked(&key, 90, Some(900)), revoked("*", 1, None)],
                200,
            )?;
            let all = revocations(conn, &expected.spec.bus)?;
            assert_eq!(all.bus.get(&key), Some(&100));
            assert_eq!(all.bus.get("*"), Some(&1));
            // Credentials that never expire keep their revocation for good.
            merge_revocations(conn, &expected.spec.bus, "bus", &[revoked(&key, 100, None)], 10_000)?;
            assert_eq!(revocations(conn, &expected.spec.bus)?.bus.len(), 2);

            merge_revocations(conn, &expected.spec.bus, "store", &[revoked("U1", 1, Some(150))], 200)?;
            assert!(revocations(conn, &expected.spec.bus)?.store.is_empty());

            set_state(conn, &expected.spec.bus, State::Deleting)?;
            revoke_all(conn, &expected.spec.bus, 75)?;
            let all = revocations(conn, &expected.spec.bus)?;
            assert_eq!(all.bus.len(), 1);
            assert_eq!(all.bus.get("*"), Some(&100));
            assert_eq!(all.store.get("*"), Some(&75));
            assert_eq!(super::colony(conn, &expected.spec.bus)?.map(|c| c.state), Some(State::Deleting));
            assert!(active(conn)?.is_empty());
            queue_root_delete(conn, &expected.spec.bus, &expected.spec.store, 77)?;
            queue_root_delete(conn, &expected.spec.bus, &expected.spec.store, 78)?;
            delete_colony(conn, &expected.spec.bus)?;
            for key in [&expected.spec.bus, &expected.spec.store] {
                assert!(reserved(conn, key, "other")?);
                assert!(reserved(conn, "other", key)?);
            }
            assert!(super::colony(conn, &expected.spec.bus)?.is_none());
            assert_eq!(revocations(conn, &expected.spec.bus)?, Revocations::default());
            Ok(())
        })
        .await
        .unwrap();
        let pending = db.run(|conn| pending_root_deletes(conn)).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!((pending[0].bus.as_str(), pending[0].queued_at), (bus.as_str(), 77));
        drop(db);

        // A restart finds the same database.
        let db = Db::open(&dir.join("operator.db")).unwrap();
        assert_eq!(db.run(|conn| pending_root_deletes(conn)).await.unwrap().len(), 1);
        remove_scratch(&dir);
    }
}
