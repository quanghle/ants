//! Accounts directory wire shapes, signatures and the shared namespace.
use ants_proto::{PermissionsVersion, accounts::reserved::*, accounts::*};
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

const ID: &str = "01912345-6789-7abc-8def-0123456789ab";

fn round_trip<T: Serialize + DeserializeOwned + Eq + std::fmt::Debug>(item: T) -> Value {
    let mut value = serde_json::to_value(&item).unwrap();
    assert_eq!(serde_json::from_value::<T>(value.clone()).unwrap(), item);
    value.sort_all_objects();
    value
}

#[test]
fn snapshot_orders_nested_fields() {
    let value = round_trip(serde_json::json!({"members": [{"role": "owner", "name": "alice"}]}));
    assert_eq!(value.to_string(), r#"{"members":[{"name":"alice","role":"owner"}]}"#);
}

#[test]
fn directory_public_fields() {
    let person_id = ID.parse().unwrap();
    let members = vec![ColonyMember { person_id, name: "alice".parse().unwrap(), role: ColonyRole::Owner }];
    let colony = String::from("A_BUS");
    let name = String::from("studio");
    let kind = ColonyKind::Team;
    let expires_at = "2026-01-01T00:00:00Z".parse().unwrap();
    let service = ServiceCreds {
        service_id: "forge".into(),
        colony: colony.clone(),
        name: name.clone(),
        user_key: "U_SERVICE".into(),
        jwt: "public-grant".into(),
        permissions_version: PermissionsVersion(3),
        expires_at,
    };
    insta::assert_json_snapshot!([
        round_trip(HandleEntry { handle: "alice".into(), person_id, state: HandleState::Active }),
        round_trip(ColonyMembership { colony: colony.clone(), name: name.clone(), kind, members: members.clone() }),
        round_trip(ColonyEntry { colony: colony.clone(), name: name.clone(), kind, state: ColonyState::Active }),
        round_trip(service.clone()),
        round_trip(ColonyEvent::ColonyCreated { colony: colony.clone(), name: name.clone(), kind }),
        round_trip(ColonyEvent::MembershipChanged { colony: colony.clone(), name: name.clone(), members }),
        round_trip(ColonyEvent::ColonyDeleted {
            colony: colony.clone(),
            name: name.clone(),
            reason: DepartureReason::Departed
        }),
        round_trip(PersonEvent::PersonDeleted { person_id, handle: "alice".into() }),
        round_trip(ServiceEvent::ServiceCredsIssued(service)),
        round_trip(ColonyCredentials {
            colony,
            name,
            kind,
            role: ColonyRole::Member,
            hub_url: "wss://hub.example".into(),
            js_domain: None,
            user_jwt: "grant".into(),
            expires_at
        }),
    ]);
}

#[test]
fn identity_and_namespace() {
    let id = ID.parse().unwrap();
    assert_eq!(PersonTag::from_tags(["other", &PersonTag::tag(&id)]), Some(id));
    assert_eq!(PersonTag::from_tags([PersonTag::tag(&id).as_str(); 2]), None);
    for bad in [ID.to_uppercase(), ID.replace("-7abc", "-4abc"), ID.replace('-', "")] {
        assert!(serde_json::from_value::<PersonId>(Value::String(bad)).is_err());
    }
    for valid in ["x", "1-a", &"a".repeat(39)] {
        validate_name(valid).unwrap();
    }
    for bad in ["", "-a", "a-", "a--b", "a_b", "A", "é", &"x".repeat(40)] {
        assert!(validate_name(bad).is_err());
    }
    for name in ["keeper", "login", "site.json", ".well-known", "healthz", "webhooks", "pulls"] {
        assert!(is_reserved(name));
    }
    for name in RESERVED_NAMES {
        assert_eq!(validate_name(name), Err(NameError::Reserved));
        assert_eq!(validate_claim(name), Err(NameError::Reserved));
    }
}

#[test]
fn marketing_routes_are_reserved_for_new_claims_only() {
    for name in ["features", "pricing", "enterprise", "security", "blog"] {
        assert!(is_claim_reserved(name), "{name}");
        assert_eq!(validate_claim(name), Err(NameError::Reserved), "{name} as a new handle, colony or team");
        assert!(!is_reserved(name), "{name}");
        assert_eq!(validate_name(name), Ok(()), "{name} as an existing owner");
    }
    for name in ["docs", "status"] {
        assert_eq!(validate_claim(name), Err(NameError::Reserved));
    }
    validate_claim("alice").unwrap();
}

#[test]
fn signed_envelope() {
    use AccountsRecordError as Error;
    let key = KeyPair::new_user();
    let signer = key.public_key();
    let mut record = SignedRecord {
        version: 1,
        signer: signer.clone(),
        seq: 2,
        issued_at: "2026-01-01T00:00:00Z".parse().unwrap(),
        payload: HandleEntry { handle: "alice".into(), person_id: ID.parse().unwrap(), state: HandleState::Active },
        signature: String::new(),
    };
    let expected = format!(
        r#"ants-accounts-record-v1
{{"issued_at":"2026-01-01T00:00:00Z","payload":{{"handle":"alice","person_id":"{ID}","state":"active"}},"seq":2,"signer":"{signer}","version":1}}"#
    );
    assert_eq!(record.signing_bytes().unwrap(), expected.as_bytes());
    record.signature = BASE64URL_NOPAD.encode(&key.sign(expected.as_bytes()).unwrap());
    round_trip(record.clone());
    record.verify(&[&KeyPair::new_user().public_key(), &signer]).unwrap();
    assert!(matches!(record.verify(&[&KeyPair::new_user().public_key()]), Err(Error::Unpinned)));
    assert!(matches!(record.verify(&[]), Err(Error::Unpinned)));
    record.payload.state = HandleState::Deleted;
    assert!(matches!(record.verify(&[&signer]), Err(Error::Signature)));
    record.seq = 0;
    assert!(matches!(record.verify(&[&signer]), Err(Error::Sequence)));
    record.seq = 2;
    record.version = 2;
    assert!(matches!(record.verify(&[&signer]), Err(Error::Version)));
    record.version = 1;
    record.signer = KeyPair::new_account().public_key();
    assert!(matches!(record.verify(&[&record.signer]), Err(Error::Signer)));
}

#[test]
fn authenticate_new_fields_before_decoding() {
    let key = KeyPair::new_user();
    let signer = key.public_key();
    let issued = "2026-01-01T00:00:00Z".parse().unwrap();
    let payload = serde_json::json!({"handle":"alice","person_id":ID,"state":"active","future":42});
    assert!(matches!(SignedRecord::sign(&key, 0, issued, ()), Err(AccountsRecordError::Sequence)));
    assert!(matches!(SignedRecord::sign(&KeyPair::new_account(), 1, issued, ()), Err(AccountsRecordError::Signer)));
    let record = SignedRecord::sign(&key, 1, issued, payload).unwrap();
    record.verify(&[&signer]).unwrap();
    let bytes = serde_json::to_vec(&record).unwrap();
    let decoded = SignedRecord::<HandleEntry>::verify_slice(&bytes, &[&signer]).unwrap();
    assert_eq!(decoded.payload.handle, "alice");
    let mut changed = serde_json::to_value(record).unwrap();
    for field in ["future", "person_id"] {
        changed["payload"][field] = Value::Null;
        assert!(matches!(
            SignedRecord::<HandleEntry>::verify_slice(&serde_json::to_vec(&changed).unwrap(), &[&signer]),
            Err(AccountsRecordError::Signature)
        ));
    }
}

#[test]
fn bus_names_stay_reserved() {
    use ants_proto::{BOOTSTRAP_USER, BuiltinAnt, REVOKED_DEVICES, UserId};
    for name in [BOOTSTRAP_USER, REVOKED_DEVICES, UserId::channel_manager().as_str(), UserId::signer().as_str()] {
        assert!(is_reserved(name), "{name}");
    }
    for builtin in BuiltinAnt::ALL {
        assert!(is_reserved(builtin.name()));
        assert!(is_reserved(builtin.id().as_str()));
    }
}

fn credentials_wire() -> (Value, String) {
    let key = KeyPair::new_user();
    let issued = "2026-01-01T00:00:00Z".parse().unwrap();
    let payload = ColonyCredentials {
        colony: "A_BUS".into(),
        name: "studio".into(),
        kind: ColonyKind::Team,
        role: ColonyRole::Member,
        hub_url: "wss://hub.example".into(),
        js_domain: None,
        user_jwt: "grant".into(),
        expires_at: "2026-01-02T00:00:00Z".parse().unwrap(),
    };
    let record = SignedRecord::sign(&key, 1, issued, payload).unwrap();
    (serde_json::to_value(record).unwrap(), key.public_key())
}

fn reject_change(wire: Value, signer: &str) {
    let bytes = serde_json::to_vec(&wire).unwrap();
    assert!(matches!(
        SignedRecord::<ColonyCredentials>::verify_slice(&bytes, &[signer]),
        Err(AccountsRecordError::Signature)
    ));
}

#[test]
fn equivalent_timestamp_changes_signature_input() {
    let (mut wire, signer) = credentials_wire();
    wire["issued_at"] = "2026-01-01T00:00:00+00:00".into();
    reject_change(wire, &signer);
}

#[test]
fn explicit_null_differs_from_omitted_domain() {
    let (mut wire, signer) = credentials_wire();
    wire["payload"]["js_domain"] = Value::Null;
    reject_change(wire, &signer);
}

#[test]
fn malformed_wire_signatures_are_rejected() {
    let (mut wire, signer) = credentials_wire();
    for signature in ["!", "AA"] {
        wire["signature"] = signature.into();
        reject_change(wire.clone(), &signer);
    }
}
