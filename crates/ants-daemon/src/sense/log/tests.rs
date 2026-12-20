//! Tests of sense's event logs on nats-server: gapless appends, stale writers, relayed streams, a stream of another
//! config, signed chains, and revocations read from the devices bucket.

use ants_proto::{DeviceRevocation, Machine, SenseId, UserId, revoked_device_key};
use ants_sense::log::{AccountVerifier, AntLog, AppendError, EventLog, NoRevocations, Revocations, read_status};
use ants_test_support::{NatsServer, scratch_dir};
use async_nats::jetstream;
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde_json::json;

use super::*;
use crate::bus;

async fn connect(server: &NatsServer) -> jetstream::Context {
    bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap().1
}

/// A user JWT of `name`, for `key`, signed by `account`.
fn jwt(account: &KeyPair, key: &KeyPair, name: &str) -> String {
    let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let claims = json!({
        "sub": key.public_key(), "iss": account.public_key(), "name": name, "iat": 1_700_000_000,
        "nats": { "type": "user", "tags": [], "version": 2 },
    });
    let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(claims.to_string().as_bytes()));
    format!("{signed}.{}", BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}

#[tokio::test]
async fn appends_are_gapless_per_identity_and_a_stale_writer_is_refused() {
    let Some(server) = NatsServer::start() else { return };
    let js = connect(&server).await;
    let log = JetStreamLog::open(&js).await.unwrap();
    let (a, b) = (SenseId::new(), SenseId::new());
    assert_eq!(log.last_sequence(&a).await.unwrap(), 0);
    assert_eq!(log.read_after(&a, 0, 10).await.unwrap(), []);
    assert_eq!(log.append(&a, b"a1".to_vec(), 0).await.unwrap(), 1);
    assert!(matches!(log.append(&a, b"stale".to_vec(), 0).await, Err(AppendError::Conflict { last: 1 })));
    assert_eq!(log.append(&b, b"b1".to_vec(), 0).await.unwrap(), 2, "another identity starts from none");
    assert!(matches!(log.append(&a, b"stale".to_vec(), 2).await, Err(AppendError::Conflict { last: 1 })));
    assert_eq!(log.append(&a, b"a2".to_vec(), 1).await.unwrap(), 3);
    assert_eq!(log.append(&a, b"a3".to_vec(), 3).await.unwrap(), 4);

    let read = log.read_after(&a, 0, 10).await.unwrap();
    let messages: Vec<_> = read.iter().map(|s| (s.sequence, s.payload.as_slice())).collect();
    assert_eq!(messages, [(1, &b"a1"[..]), (3, b"a2"), (4, b"a3")]);
    let after: Vec<_> = log.read_after(&a, 1, 1).await.unwrap().iter().map(|s| s.sequence).collect();
    assert_eq!(after, [3], "from after a sequence, at most the limit");
    assert_eq!(log.read_after(&a, 4, 10).await.unwrap(), []);
    assert_eq!(log.last_sequence(&a).await.unwrap(), 4);
    assert_eq!(log.last_sequence(&b).await.unwrap(), 2);

    let again = JetStreamLog::open(&js).await.unwrap();
    assert_eq!(again.incarnation(), log.incarnation(), "the same stream, found again");
    js.delete_stream(SENSE_STREAM).await.unwrap();
    let anew = JetStreamLog::open(&js).await.unwrap();
    assert_ne!(anew.incarnation(), log.incarnation(), "a stream created anew");
    assert_eq!(anew.last_sequence(&a).await.unwrap(), 0);
}

/// Messages a stream relayed onto an identity's subject, by direct gets naming it as their reply subject, and the ack
/// of a publish the server sent there: no read returns them, a run of them ends no read early, and an append past
/// them goes through.
#[tokio::test]
async fn messages_a_stream_relayed_onto_an_identity_are_skipped() {
    let Some(server) = NatsServer::start() else { return };
    let js = connect(&server).await;
    let log = JetStreamLog::open(&js).await.unwrap();
    let a = SenseId::new();
    let onto = subject::sense(&a);
    let relay = stream::Config {
        name: "RELAY".to_owned(),
        subjects: vec!["relay.>".to_owned()],
        allow_direct: true,
        ..Default::default()
    };
    js.create_stream(relay).await.unwrap();
    js.publish("relay.x", br#"{"forged":true}"#.to_vec().into()).await.unwrap().await.unwrap();

    assert_eq!(log.append(&a, b"a1".to_vec(), 0).await.unwrap(), 1);
    let client = js.client();
    for _ in 0..3 {
        client.publish_with_reply("$JS.API.DIRECT.GET.RELAY.relay.x", onto.clone(), "".into()).await.unwrap();
    }
    client.publish_with_reply("relay.y", onto.clone(), "{}".into()).await.unwrap();
    client.flush().await.unwrap();
    // The server stores the relays on its own time and only a read tells so: each read is a round trip, the bound
    // is for a failure.
    tokio::time::timeout(Duration::from_secs(10), async {
        while log.last_sequence(&a).await.unwrap() < 5 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .ok();
    assert_eq!(log.last_sequence(&a).await.unwrap(), 5, "three relays and an ack stored after a1");

    let sequences = async |after, limit| -> Vec<u64> {
        log.read_after(&a, after, limit).await.unwrap().iter().map(|stored| stored.sequence).collect()
    };
    assert_eq!(sequences(0, 10).await, [1]);
    assert_eq!(sequences(1, 1).await, [0u64; 0], "the log ends at a1, past the relays a batch at a time");
    assert_eq!(log.append(&a, b"a2".to_vec(), 1).await.unwrap(), 6, "appended past the relays");
    assert_eq!(sequences(0, 10).await, [1, 6]);
    assert_eq!(sequences(1, 1).await, [6], "read past the relays");
    assert!(matches!(log.append(&a, b"stale".to_vec(), 1).await, Err(AppendError::Conflict { last: 6 })));
}

#[tokio::test]
async fn a_stream_of_another_config_is_refused() {
    let Some(server) = NatsServer::start() else { return };
    let js = connect(&server).await;
    let republishing = stream::Config {
        republish: Some(stream::Republish {
            source: subject::ALL_SENSE.into(),
            destination: "ants.leak.{{wildcard(1)}}".into(),
            headers_only: false,
        }),
        ..sense_config()
    };
    js.create_stream(republishing).await.unwrap();
    let refused = JetStreamLog::open(&js).await.err().expect("refused");
    assert!(refused.to_string().contains("creating the ANTS_SENSE stream"), "{refused:#}");
}

#[tokio::test]
async fn an_ants_events_chain_and_verify_signed_with_its_credentials() {
    let Some(server) = NatsServer::start() else { return };
    let js = connect(&server).await;
    let log = JetStreamLog::open(&js).await.unwrap();
    let (account, key) = (KeyPair::new_account(), KeyPair::new_user());
    let ant: UserId = "ant1".parse().unwrap();
    let signer = AntSigner::new(&jwt(&account, &key, "ant1"), key);
    let verifier = || AccountVerifier::new(vec![account.public_key()], NoRevocations);
    let (sense, machine) = (SenseId::new(), Machine::from_hostname("m1"));
    let home = scratch_dir("sense-log-chain");

    let mut writer =
        AntLog::new(&log, signer, verifier(), sense.clone(), ant.clone(), machine.clone(), Some(home.clone())).unwrap();
    writer.catch_up().await.unwrap();
    writer.append("noted", json!({ "n": 1 })).await.unwrap();
    writer.append("noted", json!({ "n": 2 })).await.unwrap();

    let mut reader = AntLog::new(&log, AntSigner(None), verifier(), sense.clone(), ant.clone(), machine, None).unwrap();
    let read = reader.catch_up().await.unwrap();
    assert_eq!(read.iter().map(|c| c.event.data["n"].as_u64().unwrap()).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(read[1].event.prev.as_deref(), Some(read[0].stored.sha256().as_str()));
    assert_eq!(reader.chain().broken(), None);
    let status = read_status(&home).unwrap().unwrap();
    assert_eq!((status.events, status.broken, status.incarnation.as_str()), (2, None, log.incarnation()));

    let forged = AntSigner::new(&jwt(&KeyPair::new_account(), &KeyPair::new_user(), "ant1"), KeyPair::new_user());
    let mut forger = AntLog::new(&log, forged, verifier(), sense, ant, Machine::from_hostname("m2"), None).unwrap();
    forger.append("noted", json!({ "n": 3 })).await.unwrap();
    assert_eq!(reader.catch_up().await.unwrap(), [], "nothing verified");
    let at = reader.chain().broken().expect("broken");
    assert_eq!((at.index, at.sequence), (3, Some(3)), "the third event");
}

#[tokio::test]
async fn revocations_are_read_from_the_devices_bucket() {
    let Some(server) = NatsServer::start() else { return };
    let js = connect(&server).await;
    let devices = js.create_key_value(crate::hub::devices_config()).await.unwrap();
    let (revoked, kept) = (KeyPair::new_user().public_key(), KeyPair::new_user().public_key());
    let record = DeviceRevocation { key: revoked.clone(), revoked_at: 1_700_000_100, ..Default::default() };
    devices.put(revoked_device_key(&revoked), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let revocations = DeviceRevocations::new(&js, None).await.unwrap();
    assert_eq!(revocations.revoked_at(&revoked).await.unwrap(), Some(1_700_000_100));
    assert_eq!(revocations.revoked_at(&kept).await.unwrap(), None);
}
