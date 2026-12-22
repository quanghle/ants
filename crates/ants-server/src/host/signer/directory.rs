//! The accounts-bus reader keeps the last verified state and membership on disk. Renewals read only this cache.

use std::sync::Arc;
use std::time::Duration;

use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::accounts::{
    ColonyEntry, ColonyEvent, ColonyMember, ColonyMembership, ColonyState, DepartureReason, SignedRecord,
};
use anyhow::{Context as _, Result, ensure};
use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, pull},
};
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use rusqlite::{Connection, params};

use super::{Config, db::Store};
use crate::auth;

const STREAM: &str = "ANTS_ACCOUNTS";
const SUBJECT: &str = "ants.accounts.colony.";
const STATES: &str = "ants_directory_colonies";
const MEMBERS: &str = "ants_directory_members";

enum Update {
    State(ColonyState),
    Members(Vec<ColonyMember>),
}

fn apply(conn: &Connection, bus: &str, seq: u64, update: Update) -> Result<()> {
    let now = i64::try_from(auth::now()?)?;
    let seq = i64::try_from(seq)?;
    match update {
        Update::State(state) => {
            let state = match state {
                ColonyState::Active => "active",
                ColonyState::Departed => "departed",
                ColonyState::Deleted => "deleted",
            };
            conn.execute(
                "INSERT INTO directory_cache (bus_pub,colony_state,state_seq,updated_at)
                 SELECT ?1,?2,?3,?4 WHERE EXISTS(SELECT 1 FROM colonies WHERE bus_pub=?1)
                 ON CONFLICT(bus_pub) DO UPDATE SET colony_state=excluded.colony_state,
                    state_seq=excluded.state_seq,updated_at=excluded.updated_at
                 WHERE directory_cache.state_seq < excluded.state_seq",
                params![bus, state, seq, now],
            )?;
        }
        Update::Members(members) => {
            conn.execute(
                "INSERT INTO directory_cache (bus_pub,members_json,members_seq,updated_at)
                 SELECT ?1,?2,?3,?4 WHERE EXISTS(SELECT 1 FROM colonies WHERE bus_pub=?1)
                 ON CONFLICT(bus_pub) DO UPDATE SET members_json=excluded.members_json,
                    members_seq=excluded.members_seq,updated_at=excluded.updated_at
                 WHERE directory_cache.members_seq < excluded.members_seq",
                params![bus, serde_json::to_string(&members)?, seq, now],
            )?;
        }
    }
    Ok(())
}

fn event(bytes: &[u8], bus: &str, pins: &[&str]) -> Result<(u64, Update)> {
    let record = SignedRecord::<ColonyEvent>::verify_slice(bytes, pins)?;
    let (colony, change) = match record.payload {
        ColonyEvent::ColonyCreated { colony, .. } => (colony, Update::State(ColonyState::Active)),
        ColonyEvent::ColonyDeleted { colony, reason, .. } => (
            colony,
            Update::State(match reason {
                DepartureReason::Deleted => ColonyState::Deleted,
                DepartureReason::Departed => ColonyState::Departed,
            }),
        ),
        ColonyEvent::MembershipChanged { colony, members, .. } => (colony, Update::Members(members)),
    };
    ensure!(colony == bus, "directory event belongs to another colony");
    Ok((record.seq, change))
}

pub(super) fn snapshot_records(
    conn: &Connection,
    bus: &str,
    state: Option<&[u8]>,
    members: Option<&[u8]>,
    pins: &[&str],
) -> Result<()> {
    if let Some(state) = state {
        match SignedRecord::<ColonyEntry>::verify_slice(state, pins) {
            Ok(record) if record.payload.colony == bus => {
                apply(conn, bus, record.seq, Update::State(record.payload.state))?;
            }
            _ => tracing::warn!(%bus, "ignoring unverified colony directory snapshot"),
        }
    }
    if let Some(members) = members {
        match SignedRecord::<ColonyMembership>::verify_slice(members, pins) {
            Ok(record) if record.payload.colony == bus => {
                apply(conn, bus, record.seq, Update::Members(record.payload.members))?;
            }
            _ => tracing::warn!(%bus, "ignoring unverified membership directory snapshot"),
        }
    }
    Ok(())
}

struct Snapshot {
    bus: String,
    state: Option<Vec<u8>>,
    members: Option<Vec<u8>>,
}

async fn snapshots(js: jetstream::Context, db: Store, pins: Arc<[String]>, missing_only: bool) -> Result<()> {
    let colonies = db
        .run(move |conn, _| {
            let query = if missing_only {
                "SELECT c.bus_pub FROM colonies c JOIN directory_cache d USING (bus_pub)
                 WHERE c.state != 'draining' AND d.colony_state='active' AND d.members_seq=0"
            } else {
                "SELECT bus_pub FROM colonies WHERE state != 'draining'"
            };
            let mut statement = conn.prepare(query)?;
            Ok(statement.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await?;
    let states = DirectKv::new(&js, None, STATES).await.context("opening the colony directory")?;
    let members = DirectKv::new(&js, None, MEMBERS).await.context("opening the membership directory")?;
    for batch in colonies.chunks(32) {
        let snapshots = futures::stream::iter(batch.iter().cloned())
            .map(|bus| {
                let (states, members) = (states.clone(), members.clone());
                async move {
                    let state = async { if missing_only { Ok(None) } else { states.get(&bus).await } };
                    let (state, members) = tokio::try_join!(state, members.get(&bus))?;
                    Ok::<_, anyhow::Error>(Snapshot { bus, state, members })
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        let pins = pins.clone();
        db.run(move |conn, _| {
            let pins = pins.iter().map(String::as_str).collect::<Vec<_>>();
            let tx = conn.transaction()?;
            for found in snapshots {
                snapshot_records(&tx, &found.bus, found.state.as_deref(), found.members.as_deref(), &pins)?;
            }
            Ok(tx.commit()?)
        })
        .await?;
    }
    Ok(())
}

async fn refresh_member(js: jetstream::Context, db: Store, pins: Arc<[String]>, bus: String) -> Result<()> {
    let members = DirectKv::new(&js, None, MEMBERS).await?;
    if let Some(value) = members.get(&bus).await? {
        db.run(move |conn, _| {
            let pins = pins.iter().map(String::as_str).collect::<Vec<_>>();
            snapshot_records(conn, &bus, None, Some(&value), &pins)
        })
        .await?;
    }
    Ok(())
}

async fn ingest(
    db: &Store,
    pins: Arc<[String]>,
    bus: String,
    bytes: impl AsRef<[u8]> + Send + 'static,
) -> Result<bool> {
    db.run(move |conn, _| {
        let known: bool =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM colonies WHERE bus_pub=?1)", [&bus], |row| row.get(0))?;
        if !known {
            return Ok(false);
        }
        let pins = pins.iter().map(String::as_str).collect::<Vec<_>>();
        match event(bytes.as_ref(), &bus, &pins) {
            Ok((seq, update)) => {
                let created = matches!(update, Update::State(ColonyState::Active));
                apply(conn, &bus, seq, update)?;
                Ok(created)
            }
            Err(error) => {
                tracing::warn!(%error, %bus, "ignoring an unverified directory event");
                Ok(false)
            }
        }
    })
    .await
}

async fn read(config: &Config, db: &Store) -> Result<()> {
    let client = async_nats::ConnectOptions::with_credentials_file(&config.directory_credentials)
        .await?
        .custom_inbox_prefix(format!("_INBOX.dir.{}", config.directory_service))
        .connect(&config.directory_nats)
        .await?;
    read_on(config, db, jetstream::new(client)).await
}

pub(super) async fn read_on(config: &Config, db: &Store, js: jetstream::Context) -> Result<()> {
    let name = format!("dir-{}", config.directory_service);
    let stream = js.get_stream(STREAM).await?;
    let consumer = stream
        .get_or_create_consumer(
            &name,
            pull::Config {
                durable_name: Some(name.clone()),
                name: Some(name.clone()),
                ack_policy: AckPolicy::Explicit,
                filter_subjects: vec![
                    format!("{SUBJECT}>"),
                    "ants.accounts.person.>".into(),
                    format!("ants.accounts.service.{}.>", config.directory_service),
                ],
                ..Default::default()
            },
        )
        .await?;
    let mut messages = consumer.messages().await?;
    let pins: Arc<[String]> = config.directory_pins.clone().into();
    let mut resync = tokio::time::interval(Duration::from_mins(5));
    let mut newly_created = tokio::time::interval(Duration::from_secs(10));
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    newly_created.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut refresh = std::pin::pin!(futures::future::Fuse::terminated());
    let mut quick: FuturesUnordered<BoxFuture<'static, Result<()>>> = FuturesUnordered::new();
    loop {
        use futures::future::FusedFuture as _;
        tokio::select! {
            _ = resync.tick(), if refresh.is_terminated() => {
                refresh.set(snapshots(js.clone(), db.clone(), pins.clone(), false).fuse());
            }
            _ = newly_created.tick(), if refresh.is_terminated() => {
                refresh.set(snapshots(js.clone(), db.clone(), pins.clone(), true).fuse());
            }
            result = &mut refresh => {
                if let Err(error) = result {
                    tracing::warn!(%error, "could not refresh directory snapshots");
                }
            }
            Some(result) = quick.next(), if !quick.is_empty() => {
                if let Err(error) = result {
                    tracing::debug!(%error, "could not fetch the new colony's members");
                }
            }
            message = messages.next() => {
                let message = message.context("the accounts directory feed closed")??;
                if let Some(bus) = message.subject.strip_prefix(SUBJECT)
                    && ingest(db, pins.clone(), bus.to_owned(), message.payload.clone()).await?
                    && quick.len() < 32
                {
                    quick.push(refresh_member(js.clone(), db.clone(), pins.clone(), bus.to_owned()).boxed());
                }
                message.ack().await.map_err(|e| anyhow::anyhow!("acknowledging directory event: {e}"))?;
            }
        }
    }
}

pub(super) async fn run(config: &Config, db: &Store) {
    let mut attempts = 0;
    loop {
        let started = std::time::Instant::now();
        if let Err(error) = read(config, db).await {
            tracing::warn!(%error, "accounts directory reader disconnected");
        }
        if started.elapsed() > Duration::from_mins(1) {
            attempts = 0;
        }
        tokio::time::sleep(super::jitter(attempts)).await;
        attempts = attempts.saturating_add(1);
    }
}
