//! Encryption and retry invariants of the hosted signer, and the lifecycle through a real shared hub.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ants_proto::accounts::{
    ColonyEntry, ColonyKind, ColonyMember, ColonyMembership, ColonyRole, ColonyState, PersonId, SignedRecord,
};
use ants_proto::{DeviceId, RenewRequest, Uuid};
use ants_test_support::{NatsServer, remove_scratch, scratch_dir};
use data_encoding::BASE64URL_NOPAD;
use nkeys::{KeyPair, XKey};
use serde_json::{Value, json};

use super::{Config, db, directory, envelope, issuing, lifecycle, rpc, service::Signer};
use crate::{
    auth,
    host::operator::{config::Config as OperatorConfig, init, service as operator},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        Self(scratch_dir("hosted-signer"))
    }

    async fn db(&self) -> db::Store {
        envelope::init(&self.0.join("signer.kek"), 1).unwrap();
        db::Store::open(&self.0.join("signer.db"), self.0.join("signer.kek")).await.unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        remove_scratch(&self.0);
    }
}

#[tokio::test]
async fn database_lock_excludes_reopens_until_the_last_store_and_in_flight_work_are_gone() {
    let dir = Scratch::new();
    let db_path = dir.0.join("signer.db");
    let key_path = dir.0.join("signer.kek");
    let store = dir.db().await;
    let clone = store.clone();
    drop(store);
    let error = db::Store::open(&db_path, key_path.clone()).await.err().unwrap();
    assert!(error.to_string().contains("locking"), "{error:#}");

    let (started, start) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let work = tokio::spawn(async move {
        clone
            .run(move |conn, _| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                conn.query_row("SELECT count(*) FROM colonies", [], |row| row.get::<_, u32>(0))?;
                Ok(())
            })
            .await
    });
    start.await.unwrap();
    let error = db::Store::open(&db_path, key_path.clone()).await.err().unwrap();
    assert!(error.to_string().contains("locking"), "{error:#}");
    release.send(()).unwrap();
    work.await.unwrap().unwrap();

    for _ in 0..50 {
        let store = db::Store::open(&db_path, key_path.clone()).await.unwrap();
        let clone = store.clone();
        let error = db::Store::open(&db_path, key_path.clone()).await.err().unwrap();
        assert!(error.to_string().contains("locking"), "{error:#}");
        drop(store);
        let error = db::Store::open(&db_path, key_path.clone()).await.err().unwrap();
        assert!(error.to_string().contains("locking"), "{error:#}");
        clone.run(|_, _| Ok(())).await.unwrap();
        drop(clone);
    }
    db::Store::open(&db_path, key_path).await.unwrap();
}

#[tokio::test]
async fn envelope_rewrap_survives_restart_but_colony_and_kind_substitution_fail() {
    let dir = Scratch::new();
    let db = dir.db().await;
    let db_path = dir.0.join("signer.db");
    let key_path = dir.0.join("signer.kek");
    envelope::init(&key_path, 2).unwrap();
    let before = db
        .run(|conn, key| {
            let a = db::create(conn, key, "a")?;
            let b = db::create(conn, key, "b")?;
            let again = db::create(conn, key, "a")?;
            assert_eq!(a.host_spec, again.host_spec);
            assert_ne!(a.bus_pub, b.bus_pub);
            let secret = db::colony(conn, "a")?.key(key, envelope::Kind::Bus)?;
            let seed = auth::seed(&secret)?;
            let journal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
            assert_eq!(journal, "wal");
            let sync: u32 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
            assert_eq!(sync, 2);
            let tx = conn.transaction()?;
            tx.execute(
                "UPDATE colonies SET (bus_nonce,enc_bus_seed)=(store_nonce,enc_store_seed) WHERE colony_id='a'",
                [],
            )?;
            assert!(db::colony(&tx, "a")?.key(key, envelope::Kind::Bus).is_err());
            tx.rollback()?;
            let tx = conn.transaction()?;
            tx.execute(
                "UPDATE colonies SET (wrap_salt,wrap_nonce,wrapped_dek)=
                    (SELECT wrap_salt,wrap_nonce,wrapped_dek FROM colonies WHERE colony_id='b')
                    WHERE colony_id='a'",
                [],
            )?;
            assert!(db::colony(&tx, "a")?.key(key, envelope::Kind::Bus).is_err());
            tx.rollback()?;
            let encrypted: Vec<u8> =
                conn.query_row("SELECT enc_bus_seed FROM colonies WHERE colony_id='a'", [], |r| r.get(0))?;
            Ok((seed, encrypted))
        })
        .await
        .unwrap();
    for file in ["signer.db", "signer.db-wal"] {
        let bytes = std::fs::read(dir.0.join(file)).unwrap();
        assert!(!bytes.windows(before.0.len()).any(|bytes| bytes == before.0.as_bytes()));
    }

    db.rotate(2).await.unwrap();
    db.rotate(2).await.unwrap();
    drop(db);
    std::fs::remove_file(&key_path).unwrap();
    let reopened = db::Store::open(&db_path, key_path).await.unwrap();
    reopened
        .run(move |conn, key| {
            assert_eq!(key.id, 2);
            let encrypted: Vec<u8> =
                conn.query_row("SELECT enc_bus_seed FROM colonies WHERE colony_id='a'", [], |r| r.get(0))?;
            assert_eq!(encrypted, before.1);
            let actual = db::colony(conn, "a")?.key(key, envelope::Kind::Bus)?;
            assert_eq!(auth::seed(&actual)?, before.0);
            Ok(())
        })
        .await
        .unwrap();
}

fn human(user: &KeyPair, web: bool) -> issuing::Human {
    issuing::Human {
        name: "alice".parse().unwrap(),
        person_id: PersonId::generate(),
        public_key: user.public_key(),
        device_id: DeviceId::generate(),
        web,
        admin: !web,
        xkey: None,
        label: None,
    }
}

fn renewal(user: &KeyPair, current: String) -> RenewRequest {
    let mut request = RenewRequest::new("alice", KeyPair::new_user().public_key(), "host");
    request.current = current;
    request.signature = auth::sign(user, &request.signed()).unwrap();
    request
}

fn signed_renewal(renewal: issuing::Renewal) -> issuing::Signed {
    match renewal {
        issuing::Renewal::Signed(signed) => signed,
        issuing::Renewal::Refused(reason) => panic!("renewal refused: {reason}"),
    }
}

#[tokio::test]
async fn service_credential_lifetime_uses_one_issuance_second() {
    let dir = Scratch::new();
    let db = dir.db().await;
    db.run(|conn, kek| {
        let id = "a";
        db::create(conn, kek, id)?;
        db::activate(conn, id)?;
        let mut request = issuing::Service {
            role: issuing::ServiceRole::Forge,
            public_key: KeyPair::new_user().public_key(),
            ttl_seconds: None,
            machine: None,
            request_id: Uuid::now_v7(),
        };
        let mut seconds = 1_800_000_000..;
        let issued_at = seconds.start;
        let first = issuing::service_with_clock(conn, kek, id, &request, || Ok(seconds.next().unwrap()))?;
        let (claims, _) = ants_proto::verified_jwt(&first.jwt)?;
        assert_eq!(claims.iat, Some(issued_at));
        assert_eq!(claims.exp, Some(issued_at + 30 * 86_400));
        assert_eq!(claims.exp, Some(first.expires_at));
        let (record, stored_jwt, _) = issuing::previous(conn, id, &request.public_key)?.unwrap();
        assert_eq!(record.expires_at, claims.exp);
        assert_eq!(stored_jwt, first.jwt);
        let replay = issuing::service_with_clock(conn, kek, id, &request, || panic!("replay read the clock"))?;
        assert_eq!(replay.jwt, first.jwt);
        assert_eq!(replay.expires_at, first.expires_at);

        request.ttl_seconds = Some(1);
        request.request_id = Uuid::now_v7();
        let second = issuing::service_with_clock(conn, kek, id, &request, || Ok(seconds.next().unwrap()))?;
        let (claims, _) = ants_proto::verified_jwt(&second.jwt)?;
        assert_eq!(claims.iat, Some(issued_at + 1));
        assert_eq!(claims.exp, Some(issued_at + 2));
        assert_eq!(claims.exp, Some(second.expires_at));
        let (record, stored_jwt, _) = issuing::previous(conn, id, &request.public_key)?.unwrap();
        assert_eq!(record.expires_at, Some(first.expires_at));
        assert_eq!(stored_jwt, second.jwt);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revoking_either_key_of_a_renewed_device_revokes_both_keys() {
    let dir = Scratch::new();
    let db = dir.db().await;
    db.run(|conn, kek| {
        for (id, revoke_earlier) in [("earlier-key", true), ("newer-key", false)] {
            let colony = db::create(conn, kek, id)?;
            db::activate(conn, id)?;
            let original = KeyPair::new_user();
            let rotated = KeyPair::new_user();
            let mut device = human(&original, false);
            let xkey = XKey::new().public_key().parse().unwrap();
            device.xkey = Some(xkey);
            let original_jwt = issuing::human(conn, kek, id, &device, None)?.jwt;
            let members = serde_json::to_string(&[ColonyMember {
                person_id: device.person_id,
                name: device.name.clone(),
                role: ColonyRole::Owner,
            }])?;
            conn.execute(
                "INSERT INTO directory_cache VALUES (?1,'active',1,?2,2,0)",
                rusqlite::params![colony.bus_pub, members],
            )?;

            let mut attempt = RenewRequest::new("alice", rotated.public_key(), "host");
            attempt.current = original_jwt.clone();
            attempt.xkey = Some(XKey::new().public_key().parse().unwrap());
            attempt.signature = auth::sign(&original, &attempt.signed())?;
            assert!(matches!(
                issuing::renew(conn, kek, id, &attempt, None)?,
                issuing::Renewal::Refused(reason) if reason.contains("already has an encryption key")
            ));
            attempt.xkey = None;
            attempt.signature = auth::sign(&original, &attempt.signed())?;
            let rotated_jwt = signed_renewal(issuing::renew(conn, kek, id, &attempt, None)?).jwt;
            let (_, payload) = auth::verified_body(&rotated_jwt)?;
            let tags = payload["nats"]["tags"].as_array().unwrap();
            assert_eq!(ants_proto::DeviceKey::from_tags(tags.iter().filter_map(|tag| tag.as_str())), device.xkey);

            let revoked_key = if revoke_earlier { original.public_key() } else { rotated.public_key() };
            let revoked = lifecycle::revoke(conn, id, revoke_request_for(&revoked_key))?;
            let entry = ants_proto::device_entry_key(&device.name, &device.device_id);
            assert_eq!(revoked.revoked.len(), 2);
            assert_eq!(revoked.device_entries[&entry].len(), 2);
            for (key, jwt) in [(original, original_jwt), (rotated, rotated_jwt)] {
                assert!(issuing::revoked(conn, id, &key.public_key())?);
                assert!(issuing::renew(conn, kek, id, &renewal(&key, jwt), None).is_err());
            }
        }
        Ok(())
    })
    .await
    .unwrap();
}

fn revoke_request_for(key: &str) -> lifecycle::Revoke {
    lifecycle::Revoke { keys: vec![key.into()], person_id: None, request_id: None }
}

fn assistant(conn: &rusqlite::Connection, kek: &envelope::Kek, id: &str, human: &str, key: &KeyPair) -> String {
    assistant_named(conn, kek, id, human, "pa", key)
}

fn assistant_named(
    conn: &rusqlite::Connection,
    kek: &envelope::Kek,
    id: &str,
    human: &str,
    name: &str,
    key: &KeyPair,
) -> String {
    let colony = db::colony(conn, id).unwrap();
    let mut record = crate::credentials::issued::Issued::new(
        &key.public_key(),
        name,
        crate::credentials::issued::Kind::Assistant,
        None,
    )
    .unwrap();
    record.assistant_of = Some(human.parse().unwrap());
    super::enrollment::ant(conn, kek, id, &colony, record).unwrap()
}

#[tokio::test]
async fn person_offboard_selects_assistants_by_colony_and_human_name_including_legacy_names() {
    let dir = Scratch::new();
    let db = dir.db().await;
    db.run(|conn, kek| {
        for id in ["affected", "elsewhere"] {
            db::create(conn, kek, id)?;
            db::activate(conn, id)?;
        }
        let person = human(&KeyPair::new_user(), false);
        let mut legacy = human(&KeyPair::new_user(), false);
        legacy.person_id = person.person_id;
        legacy.name = "legacy".parse()?;
        let mut other = human(&KeyPair::new_user(), false);
        other.name = "other".parse()?;
        for (id, human) in [("affected", &person), ("affected", &legacy), ("elsewhere", &person), ("affected", &other)]
        {
            issuing::human(conn, kek, id, human, None)?;
        }
        let (a, b, c, d) = (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
        assistant(conn, kek, "affected", "alice", &a);
        assistant(conn, kek, "affected", "legacy", &b);
        assistant(conn, kek, "elsewhere", "alice", &c);
        assistant_named(conn, kek, "affected", "other", "other-pa", &d);
        conn.execute(
            "UPDATE issued SET person_id=NULL WHERE colony_id='affected' AND key IN (?1,?2)",
            rusqlite::params![a.public_key(), b.public_key()],
        )?;
        conn.execute("UPDATE issued SET rowid=0 WHERE colony_id='affected' AND key=?1", [b.public_key()])?;
        let request =
            lifecycle::Revoke { keys: Vec::new(), person_id: Some(person.person_id), request_id: Some(Uuid::now_v7()) };
        let result = lifecycle::revoke(conn, "affected", serde_json::from_value(serde_json::to_value(&request)?)?)?;
        assert_eq!(result.revoked.len(), 4);
        assert!(result.revoked.iter().any(|r| r.key == a.public_key()));
        assert!(result.revoked.iter().any(|r| r.key == b.public_key()));
        assert_eq!(result.assistants.iter().map(ToString::to_string).collect::<Vec<_>>(), ["pa"]);
        assert!(!issuing::revoked(conn, "elsewhere", &c.public_key())?);
        assert!(!issuing::revoked(conn, "affected", &d.public_key())?);
        let fresh = KeyPair::new_user();
        let mut rejoin = human(&KeyPair::new_user(), false);
        rejoin.person_id = person.person_id;
        issuing::human(conn, kek, "affected", &rejoin, None)?;
        assistant(conn, kek, "affected", "alice", &fresh);
        let retry = lifecycle::revoke(conn, "affected", request)?;
        assert!(!retry.offboard.contains(&rejoin.name));
        assert!(retry.offboard.contains(&legacy.name));
        assert!(retry.assistants.is_empty());
        assert!(!issuing::revoked(conn, "affected", &fresh.public_key())?);
        assert!(issuing::revoked(conn, "affected", &a.public_key())?);
        assert!(issuing::revoked(conn, "affected", &b.public_key())?);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn person_offboard_retains_identity_for_another_ants_live_key() {
    use crate::credentials::issued::{Issued, Kind};
    let dir = Scratch::new();
    let db = dir.db().await;
    db.run(|conn, kek| {
        db::create(conn, kek, "a")?;
        db::activate(conn, "a")?;
        let alice = human(&KeyPair::new_user(), false);
        issuing::human(conn, kek, "a", &alice, None)?;
        let old = KeyPair::new_user();
        assistant(conn, kek, "a", "alice", &old);
        let request =
            lifecycle::Revoke { keys: Vec::new(), person_id: Some(alice.person_id), request_id: Some(Uuid::now_v7()) };
        let first = lifecycle::revoke(conn, "a", serde_json::from_value(serde_json::to_value(&request)?)?)?;
        assert!(first.assistants.contains(&"pa".parse()?));
        let retry = lifecycle::revoke(conn, "a", serde_json::from_value(serde_json::to_value(&request)?)?)?;
        assert!(retry.assistants.contains(&"pa".parse()?));
        let colony = db::colony(conn, "a")?;
        let fresh = KeyPair::new_user();
        let ordinary = Issued::new(&fresh.public_key(), "pa", Kind::Ant, None)?;
        super::enrollment::ant(conn, kek, "a", &colony, ordinary)?;
        let retry = lifecycle::revoke(conn, "a", request)?;
        assert!(retry.assistants.is_empty());
        assert!(issuing::revoked(conn, "a", &old.public_key())?);
        assert!(!issuing::revoked(conn, "a", &fresh.public_key())?);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn person_offboard_retry_keeps_other_saved_names_after_rejoining() {
    let dir = Scratch::new();
    let db = dir.db().await;
    let (alice_key, legacy_key, elsewhere_key, unrelated_key) =
        (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
    let alice = human(&alice_key, true);
    let mut legacy = human(&legacy_key, false);
    legacy.person_id = alice.person_id;
    legacy.name = "legacy".parse().unwrap();
    let mut elsewhere = human(&elsewhere_key, false);
    elsewhere.person_id = alice.person_id;
    let mut unrelated = human(&unrelated_key, false);
    unrelated.name = "stranger".parse().unwrap();
    let person = alice.person_id;
    let request = lifecycle::Revoke { keys: Vec::new(), person_id: Some(person), request_id: Some(Uuid::now_v7()) };
    let retry = serde_json::to_value(&request).unwrap();
    db.run(move |conn, kek| {
        for colony in ["affected", "elsewhere"] {
            db::create(conn, kek, colony)?;
            db::activate(conn, colony)?;
        }
        for (colony, human) in
            [("affected", &alice), ("affected", &legacy), ("elsewhere", &elsewhere), ("affected", &unrelated)]
        {
            issuing::human(conn, kek, colony, human, None)?;
        }
        let revoked = lifecycle::revoke(conn, "affected", request)?;
        assert_eq!(revoked.offboard.iter().map(ToString::to_string).collect::<Vec<_>>(), ["alice", "legacy"]);
        assert!(issuing::revoked(conn, "affected", &alice.public_key)?);
        assert!(issuing::revoked(conn, "affected", &legacy.public_key)?);
        assert!(!issuing::revoked(conn, "elsewhere", &elsewhere.public_key)?);
        assert!(!issuing::revoked(conn, "affected", &unrelated.public_key)?);
        Ok(())
    })
    .await
    .unwrap();
    db.run(move |conn, kek| {
        let mut bob = human(&KeyPair::new_user(), true);
        bob.person_id = person;
        bob.name = "bob".parse().unwrap();
        issuing::human(conn, kek, "affected", &bob, None)?;
        let request: lifecycle::Revoke = serde_json::from_value(retry.clone())?;
        let retry_result = lifecycle::revoke(conn, "affected", request)?;
        assert_eq!(retry_result.offboard.iter().map(ToString::to_string).collect::<Vec<_>>(), ["alice", "legacy"]);
        assert!(!issuing::revoked(conn, "affected", &bob.public_key)?);
        let mut fresh_alice = human(&KeyPair::new_user(), true);
        fresh_alice.person_id = person;
        issuing::human(conn, kek, "affected", &fresh_alice, None)?;
        let request: lifecycle::Revoke = serde_json::from_value(retry)?;
        let retry_result = lifecycle::revoke(conn, "affected", request)?;
        assert_eq!(retry_result.offboard.iter().map(ToString::to_string).collect::<Vec<_>>(), ["legacy"]);
        assert!(!issuing::revoked(conn, "affected", &fresh_alice.public_key)?);
        assert!(!issuing::revoked(conn, "affected", &bob.public_key)?);
        assert!(issuing::revoked(conn, "affected", &alice_key.public_key())?);
        assert!(issuing::revoked(conn, "affected", &legacy_key.public_key())?);
        assert!(!issuing::revoked(conn, "elsewhere", &elsewhere_key.public_key())?);
        assert!(!issuing::revoked(conn, "affected", &unrelated_key.public_key())?);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn global_person_revocation_revokes_devices_in_all_colonies_and_survives_retry() {
    let dir = Scratch::new();
    let db = dir.db().await;
    let (first, second, rotated, bob) =
        (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
    let (first_key, second_key, bob_key) = (first.public_key(), second.public_key(), bob.public_key());
    let (first_for_test, second_for_test) = (first.clone(), second.clone());
    let (a, mut b, mut c) = (human(&first, false), human(&second, true), human(&bob, false));
    b.person_id = a.person_id;
    c.name = "bob".parse().unwrap();
    let person = a.person_id;
    let request = Uuid::now_v7();
    let (a_jwt, b_jwt, bob_jwt) = db
        .run(move |conn, kek| {
            for id in ["a", "b"] {
                db::create(conn, kek, id)?;
                db::activate(conn, id)?;
                let bus = db::colony(conn, id)?.bus;
                let mut members =
                    vec![ColonyMember { person_id: a.person_id, name: a.name.clone(), role: ColonyRole::Owner }];
                if id == "a" {
                    members.push(ColonyMember {
                        person_id: c.person_id,
                        name: c.name.clone(),
                        role: ColonyRole::Member,
                    });
                }
                let members = serde_json::to_string(&members)?;
                conn.execute(
                    "INSERT INTO directory_cache VALUES (?1,'active',1,?2,2,0)",
                    rusqlite::params![bus, members],
                )?;
            }
            let a_jwt = issuing::human(conn, kek, "a", &a, None)?.jwt;
            let b_jwt = issuing::human(conn, kek, "b", &b, None)?.jwt;
            let bob_jwt = issuing::human(conn, kek, "a", &c, None)?.jwt;
            let mut rotate = renewal(&first_for_test, a_jwt.clone());
            rotate.public_key = rotated.public_key();
            rotate.signature = auth::sign(&first_for_test, &rotate.signed())?;
            let rotated_jwt = signed_renewal(issuing::renew(conn, kek, "a", &rotate, None)?).jwt;
            let revoked = lifecycle::revoke_person(conn, person, request)?;
            assert_eq!(revoked.len(), 2);
            assert_eq!(revoked["a"].revoked.len(), 2);
            assert_eq!(revoked["b"].revoked.len(), 1);
            for (id, key) in [("a", first_key.clone()), ("a", rotated.public_key()), ("b", second_key.clone())] {
                assert!(issuing::revoked(conn, id, &key)?);
            }
            assert!(!issuing::revoked(conn, "a", &bob_key)?);
            assert!(issuing::renew(conn, kek, "a", &renewal(&first_for_test, a_jwt.clone()), None).is_err());
            assert!(issuing::renew(conn, kek, "a", &renewal(&rotated, rotated_jwt), None).is_err());
            assert!(issuing::renew(conn, kek, "b", &renewal(&second_for_test, b_jwt.clone()), None).is_err());
            assert!(
                issuing::human(
                    conn,
                    kek,
                    "b",
                    &issuing::Human { public_key: KeyPair::new_user().public_key(), ..b },
                    None
                )
                .is_err()
            );
            assert!(lifecycle::revoke_person(conn, person, Uuid::now_v7()).is_err());
            let retry = lifecycle::revoke_person(conn, person, request)?;
            assert_eq!(retry["a"].revoked.len(), 2);
            assert_eq!(retry["b"].revoked.len(), 1);
            assert!(issuing::renew(conn, kek, "b", &renewal(&second_for_test, b_jwt.clone()), None).is_err());
            assert!(
                issuing::human(
                    conn,
                    kek,
                    "a",
                    &issuing::Human { public_key: KeyPair::new_user().public_key(), ..a },
                    None
                )
                .is_err()
            );
            Ok((a_jwt, b_jwt, bob_jwt))
        })
        .await
        .unwrap();
    drop(db);
    let db = db::Store::open(&dir.0.join("signer.db"), dir.0.join("signer.kek")).await.unwrap();
    db.run(move |conn, kek| {
        assert!(issuing::renew(conn, kek, "a", &renewal(&first, a_jwt), None).is_err());
        assert!(issuing::renew(conn, kek, "b", &renewal(&second, b_jwt), None).is_err());
        let retry = lifecycle::revoke_person(conn, person, request)?;
        assert_eq!(retry["a"].revoked.len(), 2);
        assert_eq!(retry["b"].revoked.len(), 1);
        let mut request = RenewRequest::new("bob", KeyPair::new_user().public_key(), "host");
        request.current = bob_jwt;
        request.signature = auth::sign(&bob, &request.signed())?;
        assert!(matches!(issuing::renew(conn, kek, "a", &request, None)?, issuing::Renewal::Signed(_)));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn global_person_revocation_includes_assistants_only_in_the_persons_colonies() {
    let dir = Scratch::new();
    let db = dir.db().await;
    db.run(|conn, kek| {
        for id in ["a", "b", "unrelated"] {
            db::create(conn, kek, id)?;
            db::activate(conn, id)?;
        }
        let human = human(&KeyPair::new_user(), false);
        let mut other = human.clone();
        other.name = "other".parse()?;
        other.person_id = PersonId::generate();
        for (id, human) in [("a", &human), ("b", &human), ("unrelated", &other)] {
            issuing::human(conn, kek, id, human, None)?;
        }
        let (a, b, c) = (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
        let jwt = assistant(conn, kek, "a", "alice", &a);
        assistant(conn, kek, "b", "alice", &b);
        assistant(conn, kek, "unrelated", "alice", &c);
        conn.execute(
            "UPDATE issued SET person_id=NULL WHERE colony_id IN ('a','b') AND key IN (?1,?2)",
            rusqlite::params![a.public_key(), b.public_key()],
        )?;
        let mut renew = RenewRequest::new("pa", KeyPair::new_user().public_key(), "host");
        renew.current = jwt.clone();
        renew.signature = auth::sign(&a, &renew.signed())?;
        let error = issuing::renew(conn, kek, "a", &renew, None).unwrap_err();
        assert!(error.to_string().contains("credentials expired or have no expiry"), "{error:#}");
        let request = Uuid::now_v7();
        let revoked = lifecycle::revoke_person(conn, human.person_id, request)?;
        assert_eq!(revoked.len(), 2);
        assert!(revoked["a"].revoked.iter().any(|r| r.key == a.public_key()));
        assert!(revoked["b"].revoked.iter().any(|r| r.key == b.public_key()));
        assert!(revoked["a"].assistants.contains(&"pa".parse()?));
        assert!(revoked["b"].assistants.contains(&"pa".parse()?));
        assert!(!issuing::revoked(conn, "unrelated", &c.public_key())?);
        renew.current = jwt;
        renew.signature = auth::sign(&a, &renew.signed())?;
        let error = issuing::renew(conn, kek, "a", &renew, None).unwrap_err();
        assert!(error.to_string().contains("credentials are revoked"), "{error:#}");
        let retry = lifecycle::revoke_person(conn, human.person_id, request)?;
        assert_eq!(retry["a"].revoked, revoked["a"].revoked);
        assert_eq!(retry["b"].revoked, revoked["b"].revoked);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn global_delete_uses_a_separate_receipt_after_colony_rejoin() {
    let dir = Scratch::new();
    let db = dir.db().await;
    let first = human(&KeyPair::new_user(), true);
    let person = first.person_id;
    let request = Uuid::now_v7();
    db.run(move |conn, kek| {
        for id in ["a", "b"] {
            db::create(conn, kek, id)?;
            db::activate(conn, id)?;
        }
        issuing::human(conn, kek, "a", &first, None)?;
        let local = lifecycle::Revoke { keys: Vec::new(), person_id: Some(person), request_id: Some(request) };
        let removed = lifecycle::revoke(conn, "a", local)?;
        assert!(removed.offboard.contains(&first.name));
        let mut fresh = human(&KeyPair::new_user(), true);
        fresh.person_id = person;
        let mut other = human(&KeyPair::new_user(), true);
        other.person_id = person;
        other.name = "other".parse()?;
        issuing::human(conn, kek, "a", &fresh, None)?;
        issuing::human(conn, kek, "b", &other, None)?;
        let local = lifecycle::Revoke { keys: Vec::new(), person_id: Some(person), request_id: Some(request) };
        let retry = lifecycle::revoke(conn, "a", local)?;
        assert!(!retry.offboard.contains(&first.name));
        assert!(!issuing::revoked(conn, "a", &fresh.public_key)?);
        let global = lifecycle::revoke_person(conn, person, request)?;
        assert_eq!(global.len(), 2);
        assert!(global["a"].offboard.contains(&first.name));
        assert!(global["b"].offboard.contains(&other.name));
        assert!(issuing::revoked(conn, "a", &fresh.public_key)?);
        assert!(issuing::revoked(conn, "b", &other.public_key)?);
        let retry = lifecycle::revoke_person(conn, person, request)?;
        assert_eq!(retry["a"].offboard, global["a"].offboard);
        assert_eq!(retry["b"].offboard, global["b"].offboard);
        assert!(issuing::human(conn, kek, "a", &human(&KeyPair::new_user(), true), None).is_ok());
        Ok(())
    })
    .await
    .unwrap();
}

struct GlobalRaceHub {
    operator_task: tokio::task::JoinHandle<anyhow::Result<()>>,
    rpc_task: tokio::task::JoinHandle<anyhow::Result<()>>,
    operator_path: PathBuf,
    signer: Arc<Signer>,
    _http: RevocationHttp,
    _server: NatsServer,
}

impl Drop for GlobalRaceHub {
    fn drop(&mut self) {
        self.rpc_task.abort();
        self.operator_task.abort();
        let _ = std::fs::remove_file(&self.signer.config.socket);
        let _ = std::fs::remove_file(&self.operator_path);
    }
}

async fn global_race_hub(dir: &Path) -> Option<GlobalRaceHub> {
    let server = hub(&dir.join("operator"))?;
    let operator_path = socket_path("operator");
    let operator = operator(&dir.join("operator"), &server.url, &operator_path);
    let operator_task = tokio::spawn(operator::serve_on(
        operator.clone(),
        operator::bind(&operator_path).unwrap(),
        std::future::pending(),
    ));
    let http = RevocationHttp::start().await;
    let mut config = config(dir, &server.url, operator_path.clone());
    config.server_url = Some(http.url.clone());
    envelope::init(&config.kek, 1).unwrap();
    let signer = Signer::open(config).await.unwrap();
    let socket = signer.config.socket.clone();
    let listener = operator::bind(&socket).unwrap();
    let owner = signer.config.accounts_uids[0];
    let rpc_task = tokio::spawn(rpc::serve_unix(listener, signer.clone(), owner));
    let colony = rpc::post(&socket, "/internal/v1/colonies/a/create", &json!({})).await.unwrap();
    operator.create(&colony["host_spec"], "personal").await.unwrap();
    let mut owner = human(&KeyPair::new_user(), true);
    owner.name = "fixture-owner".parse().unwrap();
    let bootstrap = json!({
        "owner": owner,
        "services": [
            {"role":"keeper","public_key":KeyPair::new_user().public_key(),"request_id":Uuid::now_v7()},
            {"role":"channel_manager","public_key":KeyPair::new_user().public_key(),"request_id":Uuid::now_v7()}
        ]
    });
    rpc::post(&socket, "/internal/v1/colonies/a/bootstrap", &bootstrap).await.unwrap();
    Some(GlobalRaceHub { operator_task, rpc_task, operator_path, signer, _http: http, _server: server })
}

async fn wait_for_global_revocation(signer: &Signer, person: PersonId) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if signer
                .db
                .run(move |conn, _| {
                    Ok(conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM global_person_revocations WHERE person_id=?1)",
                        [person.to_string()],
                        |row| row.get::<_, bool>(0),
                    )?)
                })
                .await
                .unwrap()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn race_host_settings(signer: &Signer) -> ants_daemon::records::direct_kv::DirectKv {
    let key = KeyPair::new_user();
    let public = key.public_key();
    let jwt = signer
        .db
        .run(move |conn, kek| {
            let request = issuing::Service {
                role: issuing::ServiceRole::Host,
                public_key: public,
                ttl_seconds: None,
                machine: Some("test-host".parse()?),
                request_id: Uuid::now_v7(),
            };
            Ok(issuing::service(conn, kek, "a", &request)?.jwt)
        })
        .await
        .unwrap();
    let credentials = ants_daemon::secrets::creds::text(&jwt, &auth::seed(&key).unwrap());
    let client = async_nats::ConnectOptions::with_credentials(&credentials)
        .unwrap()
        .custom_inbox_prefix(ants_proto::host_inbox_prefix(&"test-host".parse().unwrap()))
        .connect(&signer.config.nats)
        .await
        .unwrap();
    ants_daemon::records::direct_kv::DirectKv::new(
        &async_nats::jetstream::new(client),
        None,
        ants_proto::IDENTITIES_BUCKET,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn global_revocation_rechecks_names_reused_while_waiting_for_the_colony_lock() {
    use ants_daemon::records::direct_kv::DirectKv;
    use ants_proto::{AntIdentity, IDENTITIES_BUCKET, SharedSettings};
    let dir = Scratch::new();
    let Some(hub) = global_race_hub(&dir.0).await else { return };
    let signer = &hub.signer;
    let old = human(&KeyPair::new_user(), false);
    let person = old.person_id;
    let old_key = KeyPair::new_user();
    signer
        .db
        .run(move |conn, kek| {
            issuing::human(conn, kek, "a", &old, None)?;
            assistant(conn, kek, "a", "alice", &old_key);
            Ok(())
        })
        .await
        .unwrap();
    let guard = signer.lock("a").await;
    let socket = signer.config.socket.clone();
    let request = json!({"request_id":Uuid::now_v7()});
    let removal =
        tokio::spawn(
            async move { rpc::post(&socket, &format!("/internal/v1/persons/{person}/revoke"), &request).await },
        );
    wait_for_global_revocation(signer, person).await;
    let fresh_key = KeyPair::new_user();
    let fresh = human(&fresh_key, false);
    let to_issue = fresh.clone();
    let ordinary = KeyPair::new_user();
    let ordinary_public = ordinary.public_key();
    let jwt = signer
        .db
        .run(move |conn, kek| {
            let colony = db::colony(conn, "a")?;
            let ordinary = crate::credentials::issued::Issued::new(
                &ordinary_public,
                "pa",
                crate::credentials::issued::Kind::Ant,
                None,
            )?;
            super::enrollment::ant(conn, kek, "a", &colony, ordinary)?;
            Ok(issuing::human(conn, kek, "a", &to_issue, None)?.jwt)
        })
        .await
        .unwrap();
    let credentials = ants_daemon::secrets::creds::text(&jwt, &auth::seed(&fresh_key).unwrap());
    let client = async_nats::ConnectOptions::with_credentials(&credentials)
        .unwrap()
        .custom_inbox_prefix(ants_proto::inbox_prefix(&fresh.name))
        .connect(&signer.config.nats)
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let keys = write_human_records(&humans, &fresh, &fresh_key, &jwt).await;
    let identities = DirectKv::whole(&js, None, IDENTITIES_BUCKET).await.unwrap();
    let name = "pa".parse().unwrap();
    let identity = AntIdentity::new(name, "new-owner".into(), chrono::Utc::now());
    let identity_bytes = serde_json::to_vec(&identity).unwrap();
    identities.put("pa", identity_bytes.clone()).await.unwrap();
    let settings =
        SharedSettings::new("pa".parse().unwrap(), serde_json::Map::new(), "test-host".parse().unwrap(), None);
    let settings_key = settings.key();
    let settings = serde_json::to_vec(&settings).unwrap();
    let host_settings = race_host_settings(signer).await;
    host_settings.put(&settings_key, settings.clone()).await.unwrap();
    drop(guard);
    removal.await.unwrap().unwrap();
    let mut missing = Vec::new();
    for key in keys {
        if humans.get(&key).await.unwrap().is_none() {
            missing.push(key);
        }
    }
    let identity_kept = identities.get("pa").await.unwrap() == Some(identity_bytes);
    let settings_kept = host_settings.get(&settings_key).await.unwrap() == Some(settings);
    assert!(
        missing.is_empty() && identity_kept && settings_kept,
        "{missing:?}, identity={identity_kept}, settings={settings_kept}"
    );
    let public = fresh.public_key.clone();
    assert!(!signer.db.run(move |conn, _| issuing::revoked(conn, "a", &public)).await.unwrap());
    assert!(!signer.db.run(move |conn, _| issuing::revoked(conn, "a", &ordinary.public_key())).await.unwrap());
}

struct RevocationHttp {
    url: String,
    failing: Arc<std::sync::atomic::AtomicBool>,
    lost: Arc<std::sync::atomic::AtomicBool>,
    requests: tokio::sync::mpsc::UnboundedReceiver<(String, hyper::HeaderMap, Value)>,
    task: tokio::task::JoinHandle<()>,
}

impl RevocationHttp {
    async fn start() -> Self {
        use http_body_util::{BodyExt as _, Full};
        use hyper::{Request, Response, body::Bytes, service::service_fn};
        use hyper_util::rt::TokioIo;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let committed = Arc::new(std::sync::Mutex::new(std::collections::HashMap::<String, (String, Value)>::new()));
        let (requests_tx, requests) = tokio::sync::mpsc::unbounded_channel();
        let (status, lost_status) = (failing.clone(), lost.clone());
        let task = tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let (requests_tx, status, lost, committed) =
                    (requests_tx.clone(), status.clone(), lost_status.clone(), committed.clone());
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let (requests_tx, status, lost, committed) =
                            (requests_tx.clone(), status.clone(), lost.clone(), committed.clone());
                        async move {
                            let (parts, body) = request.into_parts();
                            let path = parts.uri.path().to_owned();
                            let bytes = body.collect().await.unwrap().to_bytes();
                            let value: Value = serde_json::from_slice(&bytes).unwrap();
                            let jwt =
                                parts.headers["authorization"].to_str().unwrap().strip_prefix("Ants-Device ").unwrap();
                            let (claims, payload) = auth::verified_body(jwt).unwrap();
                            assert!(
                                payload["nats"]["tags"].as_array().unwrap().iter().any(|v| v == ants_proto::SIGNER_TAG)
                            );
                            let (timestamp, nonce, signature) = (
                                parts.headers["x-ants-timestamp"].to_str().unwrap(),
                                parts.headers["x-ants-nonce"].to_str().unwrap(),
                                parts.headers["x-ants-signature"].to_str().unwrap(),
                            );
                            let id = parts.headers["idempotency-key"].to_str().unwrap().to_owned();
                            auth::check_signature(
                                &claims.sub,
                                &ants_proto::api::signing_bytes("POST", &path, &bytes, timestamp, nonce),
                                signature,
                            )
                            .unwrap();
                            let mut committed = committed.lock().unwrap();
                            let prior = committed.get(&id);
                            if prior.is_some_and(|(key, body)| *key != claims.sub || *body != value) {
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder().status(409).body(Full::new(Bytes::from("{}"))).unwrap(),
                                );
                            }
                            let (status, answer) = if status.load(std::sync::atomic::Ordering::Relaxed) {
                                (503, json!({"code":"unavailable"}))
                            } else {
                                committed.insert(id, (claims.sub, value.clone()));
                                if lost.load(std::sync::atomic::Ordering::Relaxed) {
                                    requests_tx.send((path, parts.headers, value)).unwrap();
                                    return Ok::<_, std::convert::Infallible>(
                                        Response::builder().status(503).body(Full::new(Bytes::from("{}"))).unwrap(),
                                    );
                                }
                                (200, json!({"key":value["key"],"epoch":1}))
                            };
                            requests_tx.send((path, parts.headers, value)).unwrap();
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::from(answer.to_string())))
                                    .unwrap(),
                            )
                        }
                    });
                    hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(tcp), service)
                        .await
                        .unwrap();
                });
            }
        });
        Self { url, failing, lost, requests, task }
    }
}

impl Drop for RevocationHttp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn assert_global_acknowledgement_retry(http: &mut RevocationHttp, signer: &Signer, person: PersonId) {
    http.failing.store(true, std::sync::atomic::Ordering::Relaxed);
    let request = Uuid::now_v7();
    assert!(signer.revoke_person(person, request).await.is_err());
    let failed = http.requests.recv().await.unwrap();
    assert!(
        signer
            .db
            .run(move |conn, _| {
                let key: String = conn.query_row(
                    "SELECT key FROM issued WHERE colony_id='a' AND person_id=?1 AND json_extract(record,'$.web')=1",
                    [person.to_string()],
                    |row| row.get(0),
                )?;
                issuing::revoked(conn, "a", &key)
            })
            .await
            .unwrap()
    );
    http.failing.store(false, std::sync::atomic::Ordering::Relaxed);
    signer.revoke_person(person, request).await.unwrap();
    let retried = http.requests.recv().await.unwrap();
    assert_eq!(retried.1["idempotency-key"], failed.1["idempotency-key"]);
    assert_eq!(retried.2, failed.2);
    let jwt = |headers: &hyper::HeaderMap| {
        auth::verified(headers["authorization"].to_str().unwrap().strip_prefix("Ants-Device ").unwrap()).unwrap().sub
    };
    assert_eq!(jwt(&retried.1), jwt(&failed.1));
}

async fn assert_key_acknowledgement_retry(
    http: &mut RevocationHttp,
    signer: &Signer,
    socket: &Path,
    terminal: &issuing::Human,
    bus: &str,
) {
    let call = |operation: &'static str, body| async move {
        rpc::post(socket, &format!("/internal/v1/colonies/a/{operation}"), &body).await
    };
    http.lost.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(call("revoke", json!({ "keys": [terminal.public_key] })).await.is_err());
    let terminal_key = terminal.public_key.clone();
    assert!(signer.db.run(move |conn, _| issuing::revoked(conn, "a", &terminal_key)).await.unwrap());
    let failed = http.requests.recv().await.unwrap();
    assert_eq!(failed.0, format!("/v1/colonies/{bus}/revocations"));
    http.lost.store(false, std::sync::atomic::Ordering::Relaxed);
    let revoked = call("revoke", json!({ "keys": [terminal.public_key] })).await.unwrap();
    assert_eq!(revoked["revoked_count"]["bus"], 2);
    let retried = http.requests.recv().await.unwrap();
    assert_eq!(retried.1["idempotency-key"], failed.1["idempotency-key"]);
    assert_eq!(retried.2, failed.2);
    let jwt = |headers: &hyper::HeaderMap| {
        auth::verified(headers["authorization"].to_str().unwrap().strip_prefix("Ants-Device ").unwrap()).unwrap().sub
    };
    assert_eq!(jwt(&retried.1), jwt(&failed.1));
    let second = http.requests.recv().await.unwrap();
    assert!([retried.2["key"].as_str(), second.2["key"].as_str()].contains(&Some(terminal.public_key.as_str())));
}

#[tokio::test]
async fn verified_cached_membership_authorizes_renewal_across_restarts_until_revocation() {
    let dir = Scratch::new();
    let db = dir.db().await;
    let user = KeyPair::new_user();
    let human = human(&user, false);
    let key = human.public_key.clone();
    let (bus, signed) = db
        .run(move |conn, kek| {
            let a = db::create(conn, kek, "a")?;
            db::create(conn, kek, "b")?;
            db::activate(conn, "a")?;
            db::activate(conn, "b")?;
            let signed = issuing::human(conn, kek, "a", &human, None)?;
            let directory_key = KeyPair::new_user();
            let pinned = directory_key.public_key();
            let entry = ColonyEntry {
                colony: a.bus_pub.clone(),
                name: "a".into(),
                kind: ColonyKind::Personal,
                state: ColonyState::Active,
            };
            let membership = ColonyMembership {
                colony: a.bus_pub.clone(),
                name: "a".into(),
                kind: ColonyKind::Personal,
                members: vec![ColonyMember { person_id: human.person_id, name: human.name, role: ColonyRole::Owner }],
            };
            let state = serde_json::to_vec(&SignedRecord::sign(&directory_key, 1, chrono::Utc::now(), entry)?)?;
            let members = serde_json::to_vec(&SignedRecord::sign(&directory_key, 2, chrono::Utc::now(), membership)?)?;
            directory::snapshot_records(conn, &a.bus_pub, Some(&state), Some(&members), &[&pinned])?;
            let stale = serde_json::to_vec(&SignedRecord::sign(
                &directory_key,
                1,
                chrono::Utc::now(),
                ColonyMembership {
                    colony: a.bus_pub.clone(),
                    name: "a".into(),
                    kind: ColonyKind::Personal,
                    members: vec![],
                },
            )?)?;
            directory::snapshot_records(conn, &a.bus_pub, None, Some(&stale), &[&pinned])?;
            Ok((a.bus_pub, signed.jwt))
        })
        .await
        .unwrap();
    drop(db);
    let db = db::Store::open(&dir.0.join("signer.db"), dir.0.join("signer.kek")).await.unwrap();
    let request = renewal(&user, signed);
    db.run(move |conn, kek| {
        assert!(issuing::renew(conn, kek, "b", &request, None).is_err());
        let signed = signed_renewal(issuing::renew(conn, kek, "a", &request, None)?);
        let duplicate = signed_renewal(issuing::renew(conn, kek, "a", &request, None)?);
        assert_eq!(signed.jwt, duplicate.jwt);
        let (claims, body) = auth::verified_body(&signed.jwt)?;
        assert_eq!(claims.iss, bus);
        assert!(body["nats"]["tags"].as_array().unwrap().iter().any(|tag| tag == ants_proto::ADMIN_TAG));
        lifecycle::revoke(conn, "a", serde_json::from_value(json!({ "keys": [key] }))?)?;
        assert!(issuing::renew(conn, kek, "a", &request, None).is_err());
        Ok(())
    })
    .await
    .unwrap();
}

fn socket_path(tag: &str) -> PathBuf {
    let suffix = envelope::random::<4>().unwrap();
    PathBuf::from(format!(
        "/tmp/ants-hosted-{tag}-{}-{}.sock",
        std::process::id(),
        data_encoding::HEXLOWER.encode(&suffix)
    ))
}

fn config(path: &Path, nats: &str, operator_socket: PathBuf) -> Config {
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    Config {
        socket: socket_path("signer"),
        mtls: None,
        accounts_uids: vec![uid],
        operator_socket: Some(operator_socket),
        operator_mtls: None,
        server_url: None,
        nats: nats.into(),
        directory_nats: nats.into(),
        directory_credentials: path.join("directory.creds"),
        directory_service: "signer-test".into(),
        directory_pins: vec![KeyPair::new_user().public_key()],
        templates_dir: None,
        db: path.join("signer.db"),
        kek: path.join("signer.kek"),
    }
}

#[test]
fn revocation_endpoint_uses_the_shared_url_policy() {
    let dir = Scratch::new();
    let file = dir.0.join("signer.toml");
    let pin = KeyPair::new_user().public_key();
    for (url, error_part) in [
        ("https://service.example", None),
        ("https://service.example/", None),
        ("https://service.example:443/", None),
        ("http://127.0.0.1:8425", None),
        ("http://127.0.0.1:8425/", None),
        ("http://[::1]:8425", None),
        ("http://[::1]:8425/", None),
        ("http://service.example", Some("plain http://")),
        ("nats://service.example", Some("not an https://")),
        ("https://service.example/prefix", Some("path")),
        ("https://service.example//", Some("path")),
        ("https://service.example/.", Some("path")),
        ("https://service.example/x/..", Some("path")),
        ("https://service.example/%2F", Some("path")),
        ("https://service.example?x=private", Some("query")),
        ("https://service.example?", Some("query")),
        ("https://service.example#private", Some("fragment")),
        ("https://service.example#", Some("fragment")),
        ("https://user:private@service.example", Some("user information")),
    ] {
        let uid = config(&dir.0, "nats://localhost:4222", socket_path("operator")).accounts_uids[0];
        std::fs::write(
            &file,
            format!(
                "socket = 'signer.sock'\naccounts_uids = [{uid}]\noperator_socket = 'operator.sock'\n\
                 server_url = {url:?}\nnats = 'nats://localhost:4222'\ndirectory_nats = 'nats://localhost:4222'\n\
                 directory_credentials = 'directory.creds'\ndirectory_service = 'signer-test'\n\
                 directory_pins = [{pin:?}]\n"
            ),
        )
        .unwrap();
        let result = Config::load(&file);
        assert_eq!(result.is_ok(), error_part.is_none(), "{url}: {:?}", result.as_ref().err());
        if let Some(part) = error_part {
            let error = format!("{:#}", result.err().unwrap());
            assert!(error.contains("ants-server revocation endpoint"), "{error}");
            assert!(!error.contains(url), "{error}");
            assert!(error.contains(part), "{error}");
        } else {
            assert_eq!(result.unwrap().server_url.as_deref(), Some(url));
        }
    }
}

fn hub(dir: &Path) -> Option<NatsServer> {
    NatsServer::spawn_with(|state| {
        init::offline(&init::Args::for_test(dir, &state.join("resolver"), &state.join("js"))).unwrap();
        std::fs::read_to_string(dir.join(init::HUB_CONF)).unwrap()
    })
}

fn operator(dir: &Path, nats: &str, socket: &Path) -> Arc<operator::Operator> {
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let config = dir.join("operator.toml");
    std::fs::write(
        &config,
        format!("socket = {socket:?}\nnats = {nats:?}\n[[peers]]\nuid = {uid}\nrole = 'signer'\n[tiers.personal]\ndisk_storage = 67108864\n"),
    ).unwrap();
    operator::Operator::open(&OperatorConfig::load(&config).unwrap()).unwrap()
}

#[tokio::test]
async fn lifecycle_retries_over_a_private_socket_and_bootstraps_the_shared_hub() {
    let dir = Scratch::new();
    let Some(server) = hub(&dir.0.join("operator")) else { return };
    let operator_path = socket_path("operator");
    let operator = operator(&dir.0.join("operator"), &server.url, &operator_path);
    let op = tokio::spawn(operator::serve_on(
        operator.clone(),
        operator::bind(&operator_path).unwrap(),
        std::future::pending(),
    ));
    let mut http = RevocationHttp::start().await;
    let mut config = config(&dir.0, &server.url, operator_path.clone());
    config.server_url = Some(format!("{}/", http.url));
    let socket = config.socket.clone();
    envelope::init(&config.kek, 1).unwrap();
    let signer = Signer::open(config).await.unwrap();
    let listener = operator::bind(&socket).unwrap();
    let owner = signer.config.accounts_uids[0];
    let server = tokio::spawn(rpc::serve_unix(listener, signer.clone(), owner));
    let connections = tokio::spawn(signer.clone().connections());

    let call = |operation: &'static str, body| {
        let socket = &socket;
        async move { rpc::post(socket, &format!("/internal/v1/colonies/a/{operation}"), &body).await }
    };
    let create = call("create", json!({})).await.unwrap();
    let a = create["bus_pub"].as_str().unwrap();
    let b = call("create", json!({})).await.unwrap();
    assert_eq!(create, b);
    operator.create(&create["host_spec"], "personal").await.unwrap();

    let browser = human(&KeyPair::new_user(), true);
    let bootstrap = json!({
        "owner": browser,
        "services": [
            { "role": "keeper", "public_key": KeyPair::new_user().public_key(), "request_id": Uuid::now_v7() },
            { "role": "channel_manager", "public_key": KeyPair::new_user().public_key(), "request_id": Uuid::now_v7() },
            { "role": "forge", "public_key": KeyPair::new_user().public_key(), "request_id": Uuid::now_v7() }
        ],
    });
    let issuances = call("bootstrap", bootstrap.clone()).await.unwrap();
    assert_eq!(issuances, call("bootstrap", bootstrap).await.unwrap());
    let forge = auth::verified_body(issuances["services"][2]["jwt"].as_str().unwrap()).unwrap();
    assert_eq!(forge.0.iss, a);
    assert_eq!(forge.0.exp.unwrap() - forge.1["iat"].as_u64().unwrap(), 30 * 86_400);
    assert_eq!(issuances["services"][2]["expires_at"].as_u64(), forge.0.exp);
    let admin_key = KeyPair::new_user();
    let mut terminal = human(&admin_key, false);
    terminal.person_id = browser.person_id;
    terminal.xkey = Some(XKey::new().public_key().parse().unwrap());
    let signed = call("sign-human", serde_json::to_value(&terminal).unwrap()).await.unwrap();
    assert_eq!(signed, call("sign-human", serde_json::to_value(&terminal).unwrap()).await.unwrap());
    let other_terminal = verify_admin_wire(&signer, a, &terminal, &admin_key, signed["jwt"].as_str().unwrap()).await;
    let machine: ants_proto::Machine = "test-host".parse().unwrap();
    let host_key = KeyPair::new_user();
    let host = call(
        "sign-service",
        json!({
            "role": "host", "public_key": host_key.public_key(), "request_id": Uuid::now_v7(), "machine": machine,
        }),
    )
    .await
    .unwrap();
    verify_order_refusal(
        &signer,
        &machine,
        &admin_key,
        signed["jwt"].as_str().unwrap(),
        &host_key,
        host["jwt"].as_str().unwrap(),
    )
    .await;

    assert_key_acknowledgement_retry(&mut http, &signer, &socket, &terminal, a).await;
    let js = async_nats::jetstream::new(other_terminal);
    let devices = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    assert!(devices.get(ants_proto::device_entry_key(&terminal.name, &terminal.device_id)).await.unwrap().is_none());
    assert!(call("sign-human", serde_json::to_value(&terminal).unwrap()).await.is_err());
    assert_global_acknowledgement_retry(&mut http, &signer, browser.person_id).await;
    call("drain", json!({})).await.unwrap();
    call("drain", json!({})).await.unwrap();
    let recipient = XKey::new();
    let export_request = json!({"recipient_xkey": recipient.public_key()});
    let sealed = call("export", export_request.clone()).await.unwrap();
    assert_eq!(sealed, call("export", export_request).await.unwrap());
    let sender = XKey::from_public_key(sealed["sender_xkey"].as_str().unwrap()).unwrap();
    let ciphertext = BASE64URL_NOPAD.decode(sealed["sealed_bundle"].as_str().unwrap().as_bytes()).unwrap();
    let bytes = recipient.open(&ciphertext, &sender).unwrap();
    let bundle: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(KeyPair::from_seed(bundle["account.nk"].as_str().unwrap()).unwrap().public_key(), a);
    assert_eq!(bundle["confirm_challenge"], sealed["confirm_challenge"]);
    call("delete", json!({})).await.unwrap();
    call("delete", json!({})).await.unwrap();

    server.abort();
    connections.abort();
    op.abort();
    std::fs::remove_file(socket).unwrap();
    std::fs::remove_file(operator_path).unwrap();
}

async fn write_human_records(
    kv: &ants_daemon::records::direct_kv::DirectKv,
    human: &issuing::Human,
    key: &KeyPair,
    jwt: &str,
) -> Vec<String> {
    use ants_proto::{AssistantGrant, Confirmations, HumanEntry, PreAllow};
    let (name, assistant) = (human.name.clone(), "pa".parse().unwrap());
    let now = chrono::Utc::now();
    let mut grant = AssistantGrant::new(name.clone(), Some(assistant), now, jwt);
    grant.signature = auth::sign(key, &grant.signed()).unwrap();
    let mut pre =
        PreAllow::new(name.clone(), "pa".parse().unwrap(), vec!["dev-a/execute:cargo test*".into()], now, jwt);
    pre.signature = auth::sign(key, &pre.signed()).unwrap();
    let mut confirmations = Confirmations::new(name.clone(), Vec::new(), now, jwt);
    confirmations.signature = auth::sign(key, &confirmations.signed()).unwrap();
    let entry = HumanEntry::new(name.clone());
    let records = [
        (name.to_string(), serde_json::to_vec(&entry).unwrap()),
        (ants_proto::assistant_grant_key(&name), serde_json::to_vec(&grant).unwrap()),
        (ants_proto::pre_allow_key(&name), serde_json::to_vec(&pre).unwrap()),
        (ants_proto::confirmations_key(&name), serde_json::to_vec(&confirmations).unwrap()),
    ];
    for (key, value) in &records {
        kv.put(key, value.as_slice()).await.unwrap();
    }
    records.into_iter().map(|(key, _)| key).collect()
}

async fn live_assistant(
    host_client: &async_nats::Client,
    host_key: &KeyPair,
    host_jwt: &str,
    machine: &ants_proto::Machine,
    admin: &KeyPair,
    admin_jwt: &str,
) -> (KeyPair, String) {
    let key = KeyPair::new_user();
    let mut order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        machine.clone(),
        "pa".parse().unwrap(),
        ants_proto::AdminOp::Add { settings: serde_json::Map::new(), assistant_of: Some("alice".parse().unwrap()) },
        admin_jwt,
    );
    order.signature = auth::sign(admin, &order.signed()).unwrap();
    let mut enrollment = ants_proto::EnrollRequest::new("pa".parse().unwrap(), key.public_key(), "test-host");
    enrollment.order = Some(Box::new(order));
    enrollment.enrollment = host_jwt.to_owned();
    enrollment.signature = auth::sign(host_key, &enrollment.signed()).unwrap();
    let reply =
        wire_reply(host_client, enrollment.subject(), ants_proto::subject::enroll_reply(&enrollment.ant), &enrollment)
            .await;
    let ants_proto::EnrollReply::Approved { jwt, .. } = serde_json::from_slice(&reply.payload).unwrap() else {
        panic!("assistant not enrolled")
    };
    (key, jwt)
}

async fn connect(signer: &Signer, jwt: &str, key: &KeyPair) -> async_nats::Client {
    let credentials = ants_daemon::secrets::creds::text(jwt, &auth::seed(key).unwrap());
    let name = auth::verified(jwt).unwrap().name;
    let inbox = match ants_daemon::secrets::creds::Finding::from_jwt(jwt).unwrap().kind {
        ants_daemon::secrets::creds::Kind::Host { machine } => ants_proto::host_inbox_prefix(&machine),
        _ => ants_proto::inbox_prefix(&name.parse().unwrap()),
    };
    async_nats::ConnectOptions::with_credentials(&credentials)
        .unwrap()
        .custom_inbox_prefix(inbox)
        .connect(&signer.config.nats)
        .await
        .unwrap()
}

async fn wait_reader(reader: &ants_daemon::people::humans::Registry, owner: &ants_proto::UserId, present: bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let assistant = "pa".parse().unwrap();
            if reader.is_human(owner) == present
                && reader.honours_assistant(owner, &assistant, Some(owner)) == present
                && reader.pre_allow(owner, &assistant).is_some() == present
                && reader.confirmations(owner).is_some() == present
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn covered(reader: &ants_daemon::people::humans::Registry, owner: &ants_proto::UserId) -> bool {
    let tool = ants_proto::ToolCall {
        kind: "execute".into(),
        title: "cargo test -p ants".into(),
        input: Some(json!({"command":"cargo test -p ants"}).to_string()),
        ..Default::default()
    };
    reader.pre_allow(owner, &"pa".parse().unwrap()).is_some_and(|rules| {
        rules.rules_for(&"dev-a".parse().unwrap()).any(|rule| ants_daemon::permission::covers(rule, &tool))
    })
}

async fn assistant_renewal(signer: &Signer, key: &KeyPair, jwt: &str, person: PersonId) -> RenewRequest {
    let mut renew = RenewRequest::new("pa", KeyPair::new_user().public_key(), "host");
    renew.current = jwt.to_owned();
    renew.signature = auth::sign(key, &renew.signed()).unwrap();
    let before = renew.clone();
    let error = signer.db.run(move |conn, kek| issuing::renew(conn, kek, "a", &before, None)).await.unwrap_err();
    assert!(error.to_string().contains("credentials expired or have no expiry"), "{error:#}");
    let public = key.public_key();
    let owner = signer
        .db
        .run(move |conn, _| {
            Ok(conn.query_row("SELECT person_id FROM issued WHERE colony_id='a' AND key=?1", [public], |row| {
                row.get::<_, String>(0)
            })?)
        })
        .await
        .unwrap();
    assert_eq!(owner, person.to_string());
    let _ = connect(signer, jwt, key).await;
    renew
}

async fn assert_assistant_refused(signer: &Signer, key: &KeyPair, jwt: &str, renew: RenewRequest) {
    let credentials = ants_daemon::secrets::creds::text(jwt, &auth::seed(key).unwrap());
    assert!(
        tokio::time::timeout(
            Duration::from_secs(5),
            async_nats::ConnectOptions::with_credentials(&credentials)
                .unwrap()
                .custom_inbox_prefix(ants_proto::inbox_prefix(&"pa".parse().unwrap()))
                .connect(&signer.config.nats),
        )
        .await
        .unwrap()
        .is_err()
    );
    let error = signer.db.run(move |conn, kek| issuing::renew(conn, kek, "a", &renew, None)).await.unwrap_err();
    assert!(error.to_string().contains("credentials are revoked"), "{error:#}");
}

async fn other_human(
    signer: &Signer,
) -> (
    async_nats::jetstream::Context,
    ants_daemon::records::direct_kv::DirectKv,
    ants_daemon::records::direct_kv::DirectKv,
) {
    use ants_daemon::records::direct_kv::DirectKv;
    let key = KeyPair::new_user();
    let mut bob = human(&key, false);
    bob.name = "bob".parse().unwrap();
    let signed = signer.human("a", bob.clone()).await.unwrap();
    let js = async_nats::jetstream::new(connect(signer, &signed.jwt, &key).await);
    let identities = DirectKv::whole(&js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    humans.put("bob", serde_json::to_vec(&ants_proto::HumanEntry::new(bob.name)).unwrap()).await.unwrap();
    (js, identities, humans)
}

async fn assert_rejoined_records(
    signer: &Signer,
    owner: &issuing::Human,
    keys: &[String],
    humans: &ants_daemon::records::direct_kv::DirectKv,
    identities: &ants_daemon::records::direct_kv::DirectKv,
    host: (&async_nats::Client, &KeyPair, &str, &ants_proto::Machine),
    request: Value,
) {
    let fresh_key = KeyPair::new_user();
    let mut fresh = human(&fresh_key, false);
    fresh.person_id = owner.person_id;
    let fresh_jwt = signer.human("a", fresh.clone()).await.unwrap().jwt;
    let fresh_js = async_nats::jetstream::new(connect(signer, &fresh_jwt, &fresh_key).await);
    let fresh_records =
        ants_daemon::records::direct_kv::DirectKv::new(&fresh_js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    write_human_records(&fresh_records, &fresh, &fresh_key, &fresh_jwt).await;
    let (fresh_assistant, fresh_assistant_jwt) =
        live_assistant(host.0, host.1, host.2, host.3, &fresh_key, &fresh_jwt).await;
    let _ = connect(signer, &fresh_assistant_jwt, &fresh_assistant).await;
    let new_identity =
        ants_proto::AntIdentity::new("pa".parse().unwrap(), "fresh-assistant".into(), chrono::Utc::now());
    identities.put("pa", serde_json::to_vec(&new_identity).unwrap()).await.unwrap();
    rpc::post(&signer.config.socket, "/internal/v1/colonies/a/revoke", &request).await.unwrap();
    for key in keys {
        assert!(humans.get(key).await.unwrap().is_some(), "{key} deleted after rejoin");
    }
    assert_eq!(identities.get("pa").await.unwrap(), Some(serde_json::to_vec(&new_identity).unwrap()));
    let public = fresh_assistant.public_key();
    assert!(!signer.db.run(move |conn, _| issuing::revoked(conn, "a", &public)).await.unwrap());
}

async fn removal_owner(signer: &Signer, id: &str) -> (issuing::Human, KeyPair, String, String) {
    let key = KeyPair::new_user();
    let mut owner = human(&key, false);
    owner.xkey = Some(XKey::new().public_key().parse().unwrap());
    let mut browser = human(&KeyPair::new_user(), true);
    browser.person_id = owner.person_id;
    let bootstrap = json!({"owner":browser,"services":[
        {"role":"keeper","public_key":KeyPair::new_user().public_key(),"request_id":Uuid::now_v7()},
        {"role":"channel_manager","public_key":KeyPair::new_user().public_key(),"request_id":Uuid::now_v7()}
    ]});
    let path = format!("/internal/v1/colonies/{id}/bootstrap");
    rpc::post(&signer.config.socket, &path, &bootstrap).await.unwrap();
    let path = format!("/internal/v1/colonies/{id}/sign-human");
    let signed = rpc::post(&signer.config.socket, &path, &serde_json::to_value(&owner).unwrap()).await.unwrap();
    let jwt = signed["jwt"].as_str().unwrap().to_owned();
    let colony_id = id.to_owned();
    let bus = signer.db.run(move |conn, _| Ok(db::colony(conn, &colony_id)?.bus)).await.unwrap();
    let (name, person) = (owner.name.clone(), owner.person_id);
    let cache_bus = bus.clone();
    signer
        .db
        .run(move |conn, _| {
            let members = serde_json::to_string(&[ColonyMember { person_id: person, name, role: ColonyRole::Owner }])?;
            conn.execute(
                "INSERT INTO directory_cache VALUES (?1,'active',1,?2,2,0)",
                rusqlite::params![cache_bus, members],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    (owner, key, jwt, bus)
}

async fn removal_host(signer: &Signer, machine: &ants_proto::Machine) -> (KeyPair, String) {
    let key = KeyPair::new_user();
    let request = json!({
        "role":"host","public_key":key.public_key(),"request_id":Uuid::now_v7(),"machine":machine
    });
    let host = rpc::post(&signer.config.socket, "/internal/v1/colonies/a/sign-service", &request).await.unwrap();
    (key, host["jwt"].as_str().unwrap().to_owned())
}

async fn global_race_colony(signer: &Signer) -> (issuing::Human, KeyPair, String, KeyPair) {
    let (owner, key, jwt, _) = removal_owner(signer, "a").await;
    let assistant = KeyPair::new_user();
    let assistant_public = assistant.public_key();
    signer
        .db
        .run(move |conn, kek| {
            let colony = db::colony(conn, "a")?;
            let mut record = crate::credentials::issued::Issued::new(
                &assistant_public,
                "pa",
                crate::credentials::issued::Kind::Assistant,
                None,
            )?;
            record.assistant_of = Some("alice".parse()?);
            super::enrollment::ant(conn, kek, "a", &colony, record)?;
            Ok(())
        })
        .await
        .unwrap();
    (owner, key, jwt, assistant)
}

#[tokio::test]
async fn global_removal_preserves_names_taken_before_the_colony_lock() {
    use ants_daemon::records::direct_kv::DirectKv;
    let dir = Scratch::new();
    let Some(server) = hub(&dir.0.join("operator")) else { return };
    let operator_path = socket_path("operator");
    let operator = operator(&dir.0.join("operator"), &server.url, &operator_path);
    let op = tokio::spawn(operator::serve_on(
        operator.clone(),
        operator::bind(&operator_path).unwrap(),
        std::future::pending(),
    ));
    let http = RevocationHttp::start().await;
    let mut config = config(&dir.0, &server.url, operator_path.clone());
    config.server_url = Some(http.url.clone());
    envelope::init(&config.kek, 1).unwrap();
    let signer = Signer::open(config).await.unwrap();
    let listener = operator::bind(&signer.config.socket).unwrap();
    let server_task = tokio::spawn(rpc::serve_unix(listener, signer.clone(), signer.config.accounts_uids[0]));
    let colony = signer.db.run(|conn, kek| db::create(conn, kek, "a")).await.unwrap();
    operator.create(&colony.host_spec, "personal").await.unwrap();
    let (owner, key, jwt, assistant) = global_race_colony(&signer).await;
    let js = async_nats::jetstream::new(connect(&signer, &jwt, &key).await);
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let identities = DirectKv::whole(&js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
    let keys = write_human_records(&humans, &owner, &key, &jwt).await;
    let old = ants_proto::AntIdentity::new("pa".parse().unwrap(), "old".into(), chrono::Utc::now());
    identities.put("pa", serde_json::to_vec(&old).unwrap()).await.unwrap();
    let guard = signer.lock("a").await;
    let (running, person) = (signer.clone(), owner.person_id);
    let removal = tokio::spawn(async move { running.revoke_person(person, Uuid::now_v7()).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let key = assistant.public_key();
            if signer.db.run(move |conn, _| issuing::revoked(conn, "a", &key)).await.unwrap() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let fresh_key = KeyPair::new_user();
    let fresh = human(&fresh_key, false);
    let fresh_jwt = signer.human("a", fresh.clone()).await.unwrap().jwt;
    let ordinary = KeyPair::new_user();
    let ant = ordinary.public_key();
    signer
        .db
        .run(move |conn, kek| {
            let colony = db::colony(conn, "a")?;
            let record =
                crate::credentials::issued::Issued::new(&ant, "pa", crate::credentials::issued::Kind::Ant, None)?;
            super::enrollment::ant(conn, kek, "a", &colony, record)?;
            Ok(())
        })
        .await
        .unwrap();
    let fresh_js = async_nats::jetstream::new(connect(&signer, &fresh_jwt, &fresh_key).await);
    let fresh_humans = DirectKv::new(&fresh_js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let identities = DirectKv::whole(&fresh_js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
    write_human_records(&fresh_humans, &fresh, &fresh_key, &fresh_jwt).await;
    let taken = ants_proto::AntIdentity::new("pa".parse().unwrap(), "new".into(), chrono::Utc::now());
    identities.put("pa", serde_json::to_vec(&taken).unwrap()).await.unwrap();
    drop(guard);
    removal.await.unwrap().unwrap();
    for key in keys {
        assert!(fresh_humans.get(&key).await.unwrap().is_some(), "{key} deleted for a new owner");
    }
    assert_eq!(identities.get("pa").await.unwrap(), Some(serde_json::to_vec(&taken).unwrap()));
    assert!(signer.db.run(move |conn, _| issuing::revoked(conn, "a", &assistant.public_key())).await.unwrap());
    assert!(!signer.db.run(move |conn, _| issuing::revoked(conn, "a", &ordinary.public_key())).await.unwrap());
    op.abort();
    server_task.abort();
}

#[tokio::test]
async fn hosted_removal_waits_for_operator_ack_before_deleting_records_and_refuses_assistant_reconnect() {
    use ants_daemon::{people::humans::Registry, records::direct_kv::DirectKv};
    let dir = Scratch::new();
    let Some(server) = hub(&dir.0.join("operator")) else { return };
    let operator_path = socket_path("operator");
    let operator = operator(&dir.0.join("operator"), &server.url, &operator_path);
    let serve_operator = || {
        tokio::spawn(operator::serve_on(
            operator.clone(),
            operator::bind(&operator_path).unwrap(),
            std::future::pending(),
        ))
    };
    let mut op = serve_operator();
    let http = RevocationHttp::start().await;
    let mut config = config(&dir.0, &server.url, operator_path.clone());
    config.server_url = Some(http.url.clone());
    let socket = config.socket.clone();
    envelope::init(&config.kek, 1).unwrap();
    let signer = Signer::open(config).await.unwrap();
    let listener = operator::bind(&socket).unwrap();
    let owner = signer.config.accounts_uids[0];
    let server_task = tokio::spawn(rpc::serve_unix(listener, signer.clone(), owner));
    let connections = tokio::spawn(signer.clone().connections());
    let call = |operation: &'static str, body| {
        let socket = &socket;
        async move { rpc::post(socket, &format!("/internal/v1/colonies/a/{operation}"), &body).await }
    };
    let colony = call("create", json!({})).await.unwrap();
    operator.create(&colony["host_spec"], "personal").await.unwrap();
    let (owner, owner_key, jwt, bus) = removal_owner(&signer, "a").await;
    let jwt = &jwt;
    let human_client = connect(&signer, jwt, &owner_key).await;
    let human_js = async_nats::jetstream::new(human_client.clone());
    let humans = DirectKv::new(&human_js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let keys = write_human_records(&humans, &owner, &owner_key, jwt).await;
    let identities = DirectKv::whole(&human_js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
    let old_identity = ants_proto::AntIdentity::new("pa".parse().unwrap(), "old-assistant".into(), chrono::Utc::now());
    identities.put("pa", serde_json::to_vec(&old_identity).unwrap()).await.unwrap();
    let machine: ants_proto::Machine = "test-host".parse().unwrap();
    let (host_key, host_jwt) = removal_host(&signer, &machine).await;
    let host_client = connect(&signer, &host_jwt, &host_key).await;
    let (assistant_key, assistant_jwt) =
        live_assistant(&host_client, &host_key, &host_jwt, &machine, &owner_key, jwt).await;
    let renew = assistant_renewal(&signer, &assistant_key, &assistant_jwt, owner.person_id).await;
    let (bob_js, identities, bob_records) = other_human(&signer).await;
    let reader = Registry::new("default".parse().unwrap()).verifying_grants(Some(bus.clone()));
    let _watch = reader.watch(bob_js, ants_daemon::people::humans::RETRY);
    wait_reader(&reader, &owner.name, true).await;
    assert!(covered(&reader, &owner.name));
    op.abort();
    let _ = op.await;
    std::fs::remove_file(&operator_path).unwrap();
    let request = json!({"person_id":owner.person_id,"request_id":Uuid::now_v7()});
    assert!(call("revoke", request.clone()).await.is_err());
    for key in &keys {
        assert!(humans.get(key).await.unwrap().is_some(), "{key} deleted before operator acknowledgement");
    }
    assert!(identities.get("pa").await.unwrap().is_some());
    write_human_records(&humans, &owner, &owner_key, jwt).await;
    op = serve_operator();
    identities.put("pa", b"not an identity".to_vec()).await.unwrap();
    let error = call("revoke", request.clone()).await.unwrap_err();
    assert!(error.to_string().contains("502"), "{error:#}");
    assert!(error.to_string().contains("retiring assistant pa"), "{error:#}");
    assert!(identities.get("pa").await.unwrap().is_some());
    identities.put("pa", serde_json::to_vec(&old_identity).unwrap()).await.unwrap();
    call("revoke", request.clone()).await.unwrap();
    for key in &keys {
        assert!(bob_records.get(key).await.unwrap().is_none(), "{key} remains after retry");
    }
    assert!(identities.get("pa").await.unwrap().is_none(), "retired assistant identity remains");
    assert!(bob_records.get("bob").await.unwrap().is_some());
    assert_assistant_refused(&signer, &assistant_key, &assistant_jwt, renew).await;
    wait_reader(&reader, &owner.name, false).await;
    assert!(reader.assistant(&owner.name).is_none());
    assert!(!covered(&reader, &owner.name));
    assert_eq!(reader.owner_or_default(Some(&owner.name)), "default".parse().unwrap());
    call("revoke", request.clone()).await.unwrap();
    for key in &keys {
        assert!(bob_records.get(key).await.unwrap().is_none());
    }

    assert_rejoined_records(
        &signer,
        &owner,
        &keys,
        &bob_records,
        &identities,
        (&host_client, &host_key, &host_jwt, &machine),
        request,
    )
    .await;

    op.abort();
    server_task.abort();
    connections.abort();
    std::fs::remove_file(socket).unwrap();
    std::fs::remove_file(operator_path).unwrap();
}

async fn verify_admin_wire(
    signer: &Signer,
    bus: &str,
    terminal: &issuing::Human,
    admin_key: &KeyPair,
    current: &str,
) -> async_nats::Client {
    let key = KeyPair::new_user();
    let client = crate::credentials::push::connect_with(
        &signer.config.nats,
        &ants_daemon::secrets::creds::text(current, &auth::seed(admin_key).unwrap()),
    )
    .await
    .unwrap();
    let account = bus.to_owned();
    let member = serde_json::to_string(&[ColonyMember {
        person_id: terminal.person_id,
        name: terminal.name.clone(),
        role: ColonyRole::Owner,
    }])
    .unwrap();
    signer
        .db
        .run(move |conn, _| {
            conn.execute(
                "INSERT INTO directory_cache VALUES (?1, 'active', 1, ?2, 2, 0)",
                rusqlite::params![account, member],
            )?;
            Ok(())
        })
        .await
        .unwrap();

    let mut enroll = ants_proto::EnrollRequest::new(terminal.name.clone(), key.public_key(), "test");
    enroll.enrollment = current.to_owned();
    enroll.signature = auth::sign(admin_key, &enroll.signed()).unwrap();
    let reply = wire_reply(&client, enroll.subject(), ants_proto::subject::enroll_reply(&terminal.name), &enroll).await;
    let reply: ants_proto::EnrollReply = serde_json::from_slice(&reply.payload).unwrap();
    let ants_proto::EnrollReply::Approved { jwt, .. } = reply else {
        panic!("hosted admin enrollment was not approved: {reply:?}");
    };
    let (claims, body) = auth::verified_body(&jwt).unwrap();
    assert_eq!(claims.sub, key.public_key());
    assert_eq!(claims.iss, bus);
    let tags = body["nats"]["tags"].as_array().unwrap();
    assert!(ants_proto::is_admin(tags.iter().filter_map(|tag| tag.as_str())));
    assert_ne!(DeviceId::from_tags(tags.iter().filter_map(|tag| tag.as_str())), Some(terminal.device_id));
    let public = key.public_key();
    signer
        .db
        .run(move |conn, _| {
            let (issued, _, _) = issuing::previous(conn, "a", &public)?.unwrap();
            assert!(issued.renewed_from.is_none());
            Ok(())
        })
        .await
        .unwrap();

    let wanted = renewal(admin_key, current.to_owned());
    let reply = wire_reply(&client, wanted.subject(), ants_proto::subject::renew_reply(&wanted.name), &wanted).await;
    let renewed: ants_proto::RenewReply = serde_json::from_slice(&reply.payload).unwrap();
    assert_eq!(auth::verified(&renewed.jwt).unwrap().sub, wanted.public_key);
    let mut invalid = renewal(admin_key, current.to_owned());
    invalid.xkey = Some(XKey::new().public_key().parse().unwrap());
    invalid.signature = auth::sign(admin_key, &invalid.signed()).unwrap();
    let reply = wire_reply(&client, invalid.subject(), ants_proto::subject::renew_reply(&invalid.name), &invalid).await;
    let refused: ants_proto::RenewReply = serde_json::from_slice(&reply.payload).unwrap();
    assert_eq!(refused.public_key, invalid.public_key);
    assert!(refused.refused.is_some_and(|reason| reason.contains("already has an encryption key")));

    async_nats::ConnectOptions::with_credentials(&ants_daemon::secrets::creds::text(&jwt, &auth::seed(&key).unwrap()))
        .unwrap()
        .custom_inbox_prefix(ants_proto::inbox_prefix(&terminal.name))
        .connect(&signer.config.nats)
        .await
        .unwrap()
}

async fn verify_order_refusal(
    signer: &Signer,
    machine: &ants_proto::Machine,
    admin_key: &KeyPair,
    admin_jwt: &str,
    host_key: &KeyPair,
    host_jwt: &str,
) {
    let client = async_nats::ConnectOptions::with_credentials(&ants_daemon::secrets::creds::text(
        host_jwt,
        &auth::seed(host_key).unwrap(),
    ))
    .unwrap()
    .connect(&signer.config.nats)
    .await
    .unwrap();
    let mut order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        machine.clone(),
        "the-other-ant".parse().unwrap(),
        ants_proto::AdminOp::Add { settings: serde_json::Map::new(), assistant_of: None },
        admin_jwt,
    );
    order.signature = auth::sign(admin_key, &order.signed()).unwrap();
    let mut request =
        ants_proto::EnrollRequest::new("new-ant".parse().unwrap(), KeyPair::new_user().public_key(), "test-host");
    request.order = Some(Box::new(order));
    request.enrollment = host_jwt.to_owned();
    request.signature = auth::sign(host_key, &request.signed()).unwrap();
    let reply = wire_reply(&client, request.subject(), ants_proto::subject::enroll_reply(&request.ant), &request).await;
    let reply: ants_proto::EnrollReply = serde_json::from_slice(&reply.payload).unwrap();
    assert!(
        matches!(reply, ants_proto::EnrollReply::Rejected { reason: Some(reason), .. } if reason.contains("order names another ant"))
    );
}

async fn wire_reply(
    client: &async_nats::Client,
    request_subject: String,
    reply_subject: String,
    request: &impl serde::Serialize,
) -> async_nats::Message {
    use futures::StreamExt as _;
    let mut replies = client.subscribe(reply_subject).await.unwrap();
    client.flush().await.unwrap();
    let mut repeat = tokio::time::interval(Duration::from_millis(100));
    let value = serde_json::to_value(request).unwrap();
    let key = &value["public_key"];
    let bytes = serde_json::to_vec(&value).unwrap();
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            tokio::select! {
                _ = repeat.tick() => client.publish(request_subject.clone(), bytes.clone().into()).await.unwrap(),
                reply = replies.next() => {
                    let reply = reply.expect("NATS subscription closed");
                    let value: Value = serde_json::from_slice(&reply.payload).unwrap();
                    if &value["public_key"] == key {
                        return reply;
                    }
                },
            }
        }
    })
    .await
    .expect("no reply from hosted signer")
}

fn rss_kib() -> u64 {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps is required for the RSS benchmark");
    String::from_utf8(output.stdout).unwrap().trim().parse().unwrap()
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "load benchmark with 200 real NATS signing connections"]
async fn hosted_signer_200_colony_rss_and_latency() {
    const N: usize = 200;
    let dir = Scratch::new();
    let db = dir.db().await;
    let colonies = db
        .run(|conn, kek| {
            let mut colonies = Vec::with_capacity(N);
            for index in 0..N {
                let id = format!("colony-{index}");
                colonies.push(db::create(conn, kek, &id)?);
                db::activate(conn, &id)?;
            }
            Ok(colonies)
        })
        .await
        .unwrap();
    drop(db);
    let Some(server) = NatsServer::spawn_with(|state| {
        use crate::host::operator::{
            accounts,
            config::{TierName, Tiers},
        };
        let offline = dir.0.join("operator");
        init::offline(&init::Args::for_test(&offline, &state.join("resolver"), &state.join("js"))).unwrap();
        let signing = auth::read_seed(&offline.join("operator-signing.nk")).unwrap();
        let mut tier = Tiers::default().get(TierName::Personal);
        tier.disk_storage = 1 << 20;
        tier.mem_storage = 1 << 20;
        let limits = accounts::Limits::of(tier);
        let mut preloaded = String::from("resolver_preload: {");
        let now = auth::now().unwrap();
        for public in colonies {
            let claims = accounts::sign(
                &signing,
                &accounts::Spec::parse(&public.host_spec).unwrap(),
                &limits,
                &accounts::Revocations::default(),
                now,
            )
            .unwrap();
            use std::fmt::Write as _;
            write!(preloaded, "\n  {}: {}\n  {}: {}", public.bus_pub, claims.bus, public.store_pub, claims.store)
                .unwrap();
        }
        std::fs::read_to_string(offline.join(init::HUB_CONF)).unwrap().replacen("resolver_preload: {", &preloaded, 1)
    }) else {
        return;
    };
    let config = config(&dir.0, &server.url, dir.0.join("operator.sock"));
    let signer = Signer::open(config).await.unwrap();
    let baseline = rss_kib();
    let mut sessions = Vec::with_capacity(N);
    for index in 0..N {
        sessions.push(signer.measure_connection(&format!("colony-{index}")).await.unwrap());
    }
    let loaded = rss_kib();
    let mut latencies = Vec::new();
    let start = Instant::now();
    let futures = (0..N).map(|i| {
        let store = signer.db.clone();
        async move {
            let start = Instant::now();
            let service = issuing::Service {
                role: issuing::ServiceRole::Forge,
                public_key: KeyPair::new_user().public_key(),
                ttl_seconds: None,
                machine: None,
                request_id: Uuid::now_v7(),
            };
            store
                .run(move |conn, kek| {
                    let tx = conn.transaction()?;
                    issuing::service(&tx, kek, &format!("colony-{i}"), &service)?;
                    tx.commit()?;
                    Ok(())
                })
                .await
                .unwrap();
            start.elapsed()
        }
    });
    use futures::StreamExt as _;
    let mut pending = futures::stream::iter(futures).buffer_unordered(16);
    while let Some(latency) = pending.next().await {
        latencies.push(latency);
    }
    latencies.sort_unstable();
    assert_eq!(sessions.len(), N);
    assert_eq!(latencies.len(), N);
    println!(
        "{N} colonies: RSS {} -> {} KiB ({:.2} KiB/colony); SQLite and signing under 16 concurrent requests: p50 {:?}, p95 {:?}, p99 {:?}, wall {:?}",
        baseline,
        loaded,
        loaded.saturating_sub(baseline) as f64 / N as f64,
        latencies[N / 2 - 1],
        latencies[N * 95 / 100 - 1],
        latencies[N * 99 / 100 - 1],
        start.elapsed(),
    );
    assert!(latencies[N * 99 / 100 - 1] < Duration::from_secs(5));
}

#[tokio::test]
async fn directory_reader_commits_only_pinned_records_and_keeps_the_last_membership() {
    use ants_proto::accounts::ColonyEvent;
    use async_nats::jetstream::{self, kv, stream};

    let Some(server) = NatsServer::start() else { return };
    let dir = Scratch::new();
    let db = dir.db().await;
    let public = db.run(|conn, kek| db::create(conn, kek, "a")).await.unwrap();
    let bus = public.bus_pub;
    let owner = human(&KeyPair::new_user(), false);
    let key = KeyPair::new_user();
    let mut config = config(&dir.0, &server.url, dir.0.join("operator.sock"));
    config.directory_pins = vec![key.public_key()];
    let client = async_nats::connect(&server.url).await.unwrap();
    let js = jetstream::new(client);
    let stream = js
        .create_stream(stream::Config {
            name: "ANTS_ACCOUNTS".into(),
            subjects: vec!["ants.accounts.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let states = js
        .create_key_value(kv::Config { bucket: "ants_directory_colonies".into(), ..Default::default() })
        .await
        .unwrap();
    js.create_key_value(kv::Config { bucket: "ants_directory_members".into(), ..Default::default() }).await.unwrap();
    let state =
        ColonyEntry { colony: bus.clone(), name: "a".into(), kind: ColonyKind::Personal, state: ColonyState::Active };
    let record = SignedRecord::sign(&key, 1, chrono::Utc::now(), state).unwrap();
    states.put(&bus, serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let event = ColonyEvent::MembershipChanged {
        colony: bus.clone(),
        name: "a".into(),
        members: vec![ColonyMember { person_id: owner.person_id, name: owner.name.clone(), role: ColonyRole::Owner }],
    };
    let event = SignedRecord::sign(&key, 2, chrono::Utc::now(), event).unwrap();
    let forged = SignedRecord::sign(
        &KeyPair::new_user(),
        3,
        chrono::Utc::now(),
        ColonyEvent::MembershipChanged { colony: bus.clone(), name: "a".into(), members: Vec::new() },
    )
    .unwrap();
    let subject = format!("ants.accounts.colony.{bus}");
    for record in [event, forged] {
        js.publish(subject.clone(), serde_json::to_vec(&record).unwrap().into()).await.unwrap().await.unwrap();
    }

    let reader_db = db.clone();
    let reader = tokio::spawn(async move { directory::read_on(&config, &reader_db, js).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(mut reader) = stream.get_consumer::<jetstream::consumer::pull::Config>("dir-signer-test").await
                && reader.info().await.unwrap().ack_floor.stream_sequence == 2
            {
                let (name, bus) = (owner.name.clone(), bus.clone());
                if db.run(move |conn, _| issuing::require_member(conn, &bus, &name, owner.person_id)).await.is_ok() {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    reader.abort();
    db.run(move |conn, _| issuing::require_member(conn, &bus, &owner.name, owner.person_id)).await.unwrap();
}
