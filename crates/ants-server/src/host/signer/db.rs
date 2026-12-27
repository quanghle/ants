//! The hosted signer's WAL database. Each mutation and key use runs on the SQLite blocking worker.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result, anyhow, ensure};
use nkeys::KeyPair;
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde::Serialize;
use serde_json::Value;

use super::envelope::{Envelope, Kek, Kind, Sealed, Wrapped};
use crate::auth;
use crate::host::operator::db::Db;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS settings (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    kek_id INTEGER NOT NULL
);
INSERT OR IGNORE INTO settings VALUES (1, 1);
CREATE TABLE IF NOT EXISTS colonies (
    colony_id TEXT PRIMARY KEY,
    bus_pub TEXT UNIQUE NOT NULL,
    store_pub TEXT UNIQUE NOT NULL,
    host_spec TEXT NOT NULL,
    kek_id INTEGER NOT NULL,
    wrap_salt BLOB NOT NULL,
    wrap_nonce BLOB NOT NULL,
    wrapped_dek BLOB NOT NULL,
    bus_nonce BLOB NOT NULL,
    enc_bus_seed BLOB NOT NULL,
    store_nonce BLOB NOT NULL,
    enc_store_seed BLOB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'active', 'draining')),
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS exports (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    recipient TEXT NOT NULL,
    response TEXT NOT NULL,
    PRIMARY KEY (colony_id, recipient)
);
CREATE TABLE IF NOT EXISTS bootstrap (
    colony_id TEXT PRIMARY KEY REFERENCES colonies ON DELETE CASCADE,
    hash BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS issued (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    key TEXT NOT NULL,
    person_id TEXT,
    record TEXT NOT NULL,
    jwt TEXT NOT NULL,
    request_hash BLOB NOT NULL,
    PRIMARY KEY (colony_id, key)
);
CREATE INDEX IF NOT EXISTS issued_person ON issued (colony_id, person_id);
CREATE TABLE IF NOT EXISTS ant_orders (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    order_id TEXT NOT NULL,
    key TEXT NOT NULL,
    hash BLOB NOT NULL,
    PRIMARY KEY (colony_id, order_id)
);
CREATE TABLE IF NOT EXISTS service_requests (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    request_hash BLOB NOT NULL,
    signed TEXT NOT NULL,
    PRIMARY KEY (colony_id, request_id)
);
CREATE TABLE IF NOT EXISTS offboards (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    request_hash BLOB NOT NULL,
    names TEXT NOT NULL,
    PRIMARY KEY (colony_id, request_id)
);
CREATE TABLE IF NOT EXISTS global_person_revocations (
    person_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS revoked (
    colony_id TEXT NOT NULL REFERENCES colonies ON DELETE CASCADE,
    key TEXT NOT NULL,
    revoked_at INTEGER NOT NULL,
    expires_at INTEGER,
    PRIMARY KEY (colony_id, key)
);
CREATE TABLE IF NOT EXISTS directory_cache (
    bus_pub TEXT PRIMARY KEY,
    colony_state TEXT,
    state_seq INTEGER NOT NULL DEFAULT 0,
    members_json TEXT,
    members_seq INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);
";

#[derive(Clone)]
pub(super) struct Store {
    db: Db,
    key: Arc<Mutex<Kek>>,
    kek_file: PathBuf,
    ready: Arc<tokio::sync::Semaphore>,
    lock: Arc<Lock>,
}

struct Lock(File);

impl Lock {
    fn open(path: &Path) -> Result<Self> {
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600)
            .open(&lock_path)?;
        ensure!(file.metadata()?.is_file(), "signer database lock is not a regular file");
        file.try_lock().map_err(|error| anyhow!("locking {}: {error}", path.display()))?;
        Ok(Self(file))
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        // A forked child can briefly inherit the descriptor. Explicitly unlock so it cannot retain the lock
        // after the last owner in this process drops it.
        if let Err(error) = self.0.unlock() {
            tracing::warn!(%error, "unlocking hosted signer database");
        }
    }
}

impl Store {
    pub(super) async fn open(db: &Path, key: PathBuf) -> Result<Self> {
        let path = db.to_path_buf();
        let (conn, lock) = tokio::task::spawn_blocking(move || {
            let lock = Lock::open(&path)?;
            Ok::<_, anyhow::Error>((Db::open_with_schema(&path, SCHEMA)?, lock))
        })
        .await??;
        let kek_file = key.clone();
        let key = conn
            .run(move |conn| {
                let current = active_kek(conn)?;
                Kek::load(&key, current)
            })
            .await?;
        Ok(Self {
            db: conn,
            key: Arc::new(Mutex::new(key)),
            kek_file,
            ready: Arc::new(tokio::sync::Semaphore::new(1)),
            lock: Arc::new(lock),
        })
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection, &Kek) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let key = self.key.clone();
        let permit = self.ready.clone().acquire_owned().await?;
        let lock = self.lock.clone();
        self.db
            .run(move |conn| {
                let (_lock, _permit) = (lock, permit);
                let key = key.lock().map_err(|_| anyhow!("the signer key lock failed"))?;
                ensure!(active_kek(conn)? == key.id, "KEK changed in another process");
                f(conn, &key)
            })
            .await
    }

    pub(super) async fn rotate(&self, id: u32) -> Result<()> {
        let (path, key) = (self.kek_file.clone(), self.key.clone());
        let permit = self.ready.clone().acquire_owned().await?;
        let lock = self.lock.clone();
        self.db
            .run(move |conn| {
                let (_lock, _permit) = (lock, permit);
                let mut key = key.lock().map_err(|_| anyhow!("the signer key lock failed"))?;
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ensure!(active_kek(&tx)? == key.id, "KEK changed in another process");
                if id == key.id {
                    return Ok(());
                }
                ensure!(id > key.id, "a rotation needs a newer KEK identifier");
                let next = Kek::load(&path, id)?;
                {
                    let mut read =
                        tx.prepare("SELECT bus_pub, kek_id, wrap_salt, wrap_nonce, wrapped_dek FROM colonies")?;
                    let rows = read
                        .query_map([], |row| Ok((row.get::<_, String>(0)?, wrapped(row, 1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    drop(read);
                    let mut write = tx.prepare(
                        "UPDATE colonies SET kek_id=?2, wrap_salt=?3, wrap_nonce=?4, wrapped_dek=?5 WHERE bus_pub=?1",
                    )?;
                    for (bus, old) in rows {
                        let wrapped = old.rewrap(&key, &next, &bus)?;
                        write.execute(params![
                            bus,
                            wrapped.kek_id,
                            wrapped.salt,
                            wrapped.dek.nonce,
                            wrapped.dek.bytes
                        ])?;
                    }
                }
                tx.execute("UPDATE settings SET kek_id=?1 WHERE singleton=1", [id])?;
                tx.commit()?;
                *key = next;
                Ok(())
            })
            .await
    }
}

fn active_kek(conn: &Connection) -> Result<u32> {
    Ok(conn.query_row("SELECT kek_id FROM settings WHERE singleton=1", [], |row| row.get(0))?)
}

#[derive(Debug, Serialize)]
pub(super) struct Public {
    pub(super) bus_pub: String,
    pub(super) store_pub: String,
    pub(super) host_spec: Value,
}

pub(super) fn create(conn: &mut Connection, kek: &Kek, id: &str) -> Result<Public> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some((bus_pub, store_pub, spec)) = tx
        .query_row("SELECT bus_pub, store_pub, host_spec FROM colonies WHERE colony_id=?1", [id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?))
        })
        .optional()?
    {
        return Ok(Public { bus_pub, store_pub, host_spec: serde_json::from_str(&spec)? });
    }
    let bus = KeyPair::new_account();
    let store = KeyPair::new_account();
    let public = Public {
        bus_pub: bus.public_key(),
        store_pub: store.public_key(),
        host_spec: auth::host_spec_for(&bus.public_key(), &store)?,
    };
    let Envelope { wrapped, bus, store } = Envelope::new(kek, &bus, &store)?;
    tx.execute(
        "INSERT INTO colonies VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'pending', ?13)",
        params![
            id,
            public.bus_pub,
            public.store_pub,
            public.host_spec.to_string(),
            wrapped.kek_id,
            wrapped.salt,
            wrapped.dek.nonce,
            wrapped.dek.bytes,
            bus.nonce,
            bus.bytes,
            store.nonce,
            store.bytes,
            i64::try_from(auth::now()?)?
        ],
    )?;
    tx.commit()?;
    Ok(public)
}

fn wrapped(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<Wrapped> {
    Ok(Wrapped {
        kek_id: row.get(at)?,
        salt: row.get(at + 1)?,
        dek: Sealed { nonce: row.get(at + 2)?, bytes: row.get(at + 3)? },
    })
}

pub(super) struct Colony {
    pub(super) bus: String,
    store: String,
    state: String,
    envelope: Envelope,
}

impl Colony {
    pub(super) fn key(&self, kek: &Kek, kind: Kind) -> Result<KeyPair> {
        self.envelope.key(kek, &self.bus, &self.store, kind)
    }

    pub(super) fn require_live(&self) -> Result<()> {
        ensure!(self.state != "draining", "colony is draining");
        Ok(())
    }

    pub(super) fn is_active(&self) -> bool {
        self.state == "active"
    }

    pub(super) fn require_active(&self) -> Result<()> {
        ensure!(self.is_active(), "colony is not active");
        Ok(())
    }

    pub(super) fn require_draining(&self) -> Result<()> {
        ensure!(self.state == "draining", "colony must be drained");
        Ok(())
    }
}

pub(super) fn colony(conn: &Connection, id: &str) -> Result<Colony> {
    conn.query_row(
        "SELECT bus_pub, store_pub, state, kek_id, wrap_salt, wrap_nonce, wrapped_dek,
                bus_nonce, enc_bus_seed, store_nonce, enc_store_seed
         FROM colonies WHERE colony_id=?1",
        [id],
        |row| {
            Ok(Colony {
                bus: row.get(0)?,
                store: row.get(1)?,
                state: row.get(2)?,
                envelope: Envelope {
                    wrapped: wrapped(row, 3)?,
                    bus: Sealed { nonce: row.get(7)?, bytes: row.get(8)? },
                    store: Sealed { nonce: row.get(9)?, bytes: row.get(10)? },
                },
            })
        },
    )
    .optional()?
    .context("unknown colony")
}

pub(super) fn active(conn: &Connection) -> Result<Vec<String>> {
    let mut query = conn.prepare("SELECT colony_id FROM colonies WHERE state='active'")?;
    Ok(query.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn activate(conn: &Connection, id: &str) -> Result<()> {
    let affected =
        conn.execute("UPDATE colonies SET state='active' WHERE colony_id=?1 AND state IN ('pending','active')", [id])?;
    ensure!(affected == 1, "colony is missing or draining");
    Ok(())
}

pub(super) fn drain(conn: &Connection, id: &str) -> Result<()> {
    conn.execute("UPDATE colonies SET state='draining' WHERE colony_id=?1", [id])?;
    Ok(())
}

pub(super) fn delete(conn: &mut Connection, id: &str) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let state: Option<String> =
        tx.query_row("SELECT state FROM colonies WHERE colony_id=?1", [id], |row| row.get(0)).optional()?;
    if let Some(state) = state {
        ensure!(state == "draining", "colony must be drained");
        tx.execute(
            "DELETE FROM directory_cache WHERE bus_pub=(SELECT bus_pub FROM colonies WHERE colony_id=?1)",
            [id],
        )?;
        tx.execute("DELETE FROM colonies WHERE colony_id=?1", [id])?;
    }
    Ok(tx.commit()?)
}

#[cfg(test)]
mod tests {
    use ants_test_support::{remove_scratch, scratch_dir};

    use super::*;

    #[test]
    fn dropping_the_last_lock_owner_releases_it_even_if_a_descriptor_was_inherited() {
        let dir = scratch_dir("hosted-signer-lock");
        let path = dir.join("signer.db");
        let lock = Lock::open(&path).unwrap();
        let inherited = lock.0.try_clone().unwrap();
        assert!(Lock::open(&path).is_err());
        drop(lock);

        let reopened = Lock::open(&path).unwrap();
        assert!(Lock::open(&path).is_err());
        drop(reopened);
        drop(inherited);
        remove_scratch(&dir);
    }
}
