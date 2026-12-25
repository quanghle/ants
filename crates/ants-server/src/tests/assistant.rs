//! Real HTTP assistant consent and spend tests against signed principals and stored effects.

use super::*;
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{AssistantGrant, Confirmations, PreAllow, UserId};
use chrono::DateTime;

fn signed_grant(key: &KeyPair, jwt: &str, assistant: &str, issued: DateTime<Utc>) -> AssistantGrant {
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some(assistant.parse().unwrap()), issued, jwt);
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    grant
}

fn signed_rules(key: &KeyPair, jwt: &str, rules: &[&str], issued: DateTime<Utc>) -> PreAllow {
    let mut value = PreAllow::new(
        "alice".parse().unwrap(),
        "dev-a".parse().unwrap(),
        rules.iter().map(|rule| (*rule).into()).collect(),
        issued,
        jwt,
    );
    value.signature = BASE64URL_NOPAD.encode(&key.sign(&value.signed()).unwrap());
    value
}

#[tokio::test]
async fn assistant_grant_and_consent_are_signed_owned_and_revisioned() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::devices_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let kv = DirectKv::whole(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let other = KeyPair::new_user();
    let other_jwt = f.jwt(&other, "bob", "human");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-b", "assistant");
    let path = f.path("/humans/alice/assistant");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    assert_eq!(f.signed("GET", &f.path("/humans/bob/assistant"), &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    let mut grant = signed_grant(&key, &jwt, "dev-a", Utc::now());
    assert_eq!(
        request(&f, "PUT", &path, &other_jwt, &other, &grant, (Uuid::now_v7(), None)).await.2["code"],
        "not_yours"
    );
    assert_eq!(request(&f, "PUT", &path, &web_jwt, &web, &grant, (Uuid::now_v7(), None)).await.2["code"], "forbidden");
    let mut forged = grant.clone();
    forged.signature = BASE64URL_NOPAD.encode(&other.sign(&grant.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &forged, (Uuid::now_v7(), None)).await.2["code"], "bad_signature");
    let id = Uuid::now_v7();
    let (status, headers, value) = request(&f, "PUT", &path, &jwt, &key, &grant, (id, Some("\"0\""))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let revision = headers["etag"].to_str().unwrap();
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &grant, (id, None)).await.2, value);
    assert_eq!(f.signed("GET", &path, &web_jwt, &web, b"").await.2["assistant"], "dev-a");
    assert_eq!(f.signed("GET", &path, &ant_jwt, &ant, b"").await.2["assistant"], "dev-a");
    assert_eq!(f.signed("GET", &path, &assistant_jwt, &assistant, b"").await.2["assistant"], "dev-a");
    let (stored, rev) = kv.lookup_last(&grant.key()).await.unwrap();
    assert!(
        matches!(stored, Lookup::Value(bytes) if serde_json::from_slice::<AssistantGrant>(&bytes).unwrap() == grant)
    );
    assert_eq!(revision, format!("\"{rev}\""));
    assert!(rev > 0);
    let exact =
        kv.update_as_revision("etag-test", b"first".to_vec(), 0, &Uuid::now_v7().to_string()).await.unwrap().unwrap();
    assert_eq!(kv.lookup_last("etag-test").await.unwrap().1, exact);
    let later = kv
        .update_as_revision("etag-test", b"second".to_vec(), exact, &Uuid::now_v7().to_string())
        .await
        .unwrap()
        .unwrap();
    assert!(later > exact);
    assert_eq!(kv.lookup_last("etag-test").await.unwrap().1, later);
    grant.issued_at += chrono::Duration::seconds(1);
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    assert_eq!(
        request(&f, "PUT", &path, &jwt, &key, &grant, (Uuid::now_v7(), Some("\"0\""))).await.2["code"],
        "conflict"
    );
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &grant, (id, None)).await.2["code"], "idempotency_conflict");
    let pre = f.path("/humans/alice/assistant/pre-allow");
    let rules = signed_rules(&key, &jwt, &["*/fetch"], Utc::now());
    assert_eq!(request(&f, "PUT", &pre, &jwt, &key, &rules, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &pre, &jwt, &key, b"").await.2["rules"], json!(["*/fetch"]));
    let confirmations = f.path("/humans/alice/assistant/confirmations");
    let mut consent = Confirmations::new("alice".parse().unwrap(), vec![], Utc::now(), jwt.clone());
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    assert_eq!(
        request(&f, "PUT", &confirmations, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.0,
        StatusCode::OK
    );
    assert_eq!(f.signed("GET", &confirmations, &jwt, &key, b"").await.2["acts"], json!([]));
    for (jwt, key) in [(&web_jwt, &web), (&ant_jwt, &ant), (&assistant_jwt, &assistant), (&other_jwt, &other)] {
        assert_eq!(f.signed("GET", &pre, jwt, key, b"").await.2["rules"], json!(["*/fetch"]));
        assert_eq!(f.signed("GET", &confirmations, jwt, key, b"").await.2["acts"], json!([]));
    }
    let act = ants_proto::Act::Decision {
        ant: "dev-a".parse().unwrap(),
        request_id: Uuid::now_v7(),
        verdict: ants_proto::Verdict::AllowOnce,
    };
    let mut missing = Confirmations::new(
        "alice".parse().unwrap(),
        vec![ants_proto::ConfirmedAct {
            assistant: "dev-a".parse().unwrap(),
            act,
            answer: ants_proto::ActAnswer::Confirm,
            until: Utc::now() + chrono::Duration::hours(1),
        }],
        Utc::now(),
        jwt.clone(),
    );
    missing.signature = BASE64URL_NOPAD.encode(&key.sign(&missing.signed()).unwrap());
    assert_eq!(
        request(&f, "PUT", &confirmations, &jwt, &key, &missing, (Uuid::now_v7(), None)).await.2["code"],
        "refused"
    );
}

#[tokio::test]
async fn assistant_held_and_spend_are_typed_and_fenced() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let sessions = js.create_key_value(ants_daemon::hub::kept_config(ants_proto::SESSIONS_BUCKET)).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-b", "assistant");
    let held = f.path("/humans/alice/assistant/held");
    let (status, _, value) = f.signed("GET", &held, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["orders"], json!([]));
    assert_eq!(value["decisions"], json!([]));
    assert_eq!(f.signed("GET", &held, &web_jwt, &web, b"").await.0, StatusCode::FORBIDDEN);
    assert_eq!(f.signed("GET", &held, &ant_jwt, &ant, b"").await.0, StatusCode::FORBIDDEN);
    assert_eq!(f.signed("GET", &held, &assistant_jwt, &assistant, b"").await.0, StatusCode::OK);
    let bob = f.path("/humans/bob/assistant/held");
    assert_eq!(f.signed("GET", &bob, &assistant_jwt, &assistant, b"").await.2["code"], "not_yours");
    let today = Utc::now().date_naive().format("%Y-%m-%d").to_string();
    let name: UserId = "dev-a".parse().unwrap();
    put(&sessions, &ants_proto::daily_spend_key(&name, &today), &json!({"tokens":12,"cost":0.5})).await;
    let spend = f.path("/spend?days=2");
    let (status, _, value) = f.signed("GET", &spend, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["ant"], "dev-a");
    assert_eq!(value["items"][0]["total"]["tokens"], 12);
    assert_eq!(f.signed("GET", &spend, &ant_jwt, &ant, b"").await.0, StatusCode::FORBIDDEN);
    assert_eq!(f.signed("GET", &spend, &web_jwt, &web, b"").await.0, StatusCode::FORBIDDEN);
    assert_eq!(f.signed("GET", &spend, &assistant_jwt, &assistant, b"").await.0, StatusCode::OK);
    let own = f.path("/spend/dev-a?days=1");
    assert_eq!(f.signed("GET", &own, &assistant_jwt, &assistant, b"").await.2["items"][0]["total"]["tokens"], 12);
    assert_eq!(f.signed("GET", &f.path("/spend?days=0"), &jwt, &key, b"").await.2["code"], "invalid_request");
    assert_eq!(f.signed("GET", &f.path("/spend?days=bad"), &jwt, &key, b"").await.2["code"], "invalid_request");
    assert_eq!(f.signed("GET", &f.path("/spend?thread=bad!"), &jwt, &key, b"").await.2["code"], "invalid_request");
    let (status, _, value) = f.signed("GET", &f.path("/spend/dev-a?days=1"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["threads"], json!([]));
    let thread = "thread".parse().unwrap();
    let ledger = ants_daemon::limits::caps::Ledger::kv(
        DirectKv::whole(&js, None, ants_proto::SESSIONS_BUCKET).await.unwrap(),
        name.clone(),
        Default::default(),
    );
    ledger.record(&thread, &ants_daemon::harness::Spend::Tokens(0)).await.unwrap();
    let (status, _, value) = f.signed("GET", &f.path("/spend/dev-a?thread=thread"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["total"]["tokens"], 0);
}

#[tokio::test]
async fn assistant_spend_selects_unique_ambiguous_and_unknown_thread_prefixes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let sessions = js.create_key_value(ants_daemon::hub::kept_config(ants_proto::SESSIONS_BUCKET)).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for thread in ["prefix-one", "prefix-two", "unique-thread"] {
        let thread = thread.parse().unwrap();
        put(
            &sessions,
            &ants_proto::thread_spend_key(&"dev-a".parse().unwrap(), &thread),
            &json!({
                "tokens":1,"cost":0,"total":{"tokens":1,"cost":0}
            }),
        )
        .await;
    }
    let path = f.path("/spend/dev-a?thread=unique");
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread"], "unique-thread");
    for (prefix, status) in [("prefix", StatusCode::BAD_REQUEST), ("unknown", StatusCode::NOT_FOUND)] {
        let path = f.path(&format!("/spend/dev-a?thread={prefix}"));
        assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.0, status);
    }
    let path = f.path("/spend/dev-a?thread=prefix-one");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["items"][0]["thread"], "prefix-one");
}

#[tokio::test]
async fn assistant_spend_last_uses_the_callers_latest_message_and_skips_summaries_and_forged_entries() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let sessions = js.create_key_value(ants_daemon::hub::kept_config(ants_proto::SESSIONS_BUCKET)).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-b", "assistant");
    let path = f.path("/spend/dev-a?thread=last");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    for thread in ["human-thread", "assistant-thread", "forged-thread"] {
        let thread = thread.parse().unwrap();
        put(
            &sessions,
            &ants_proto::thread_spend_key(&"dev-a".parse().unwrap(), &thread),
            &json!({
                "tokens":1,"cost":0,"total":{"tokens":1,"cost":0}
            }),
        )
        .await;
    }
    let human = ants_proto::Envelope::on_thread(
        "human-thread".parse().unwrap(),
        "alice".parse().unwrap(),
        "dev-a".parse().unwrap(),
        "human",
    );
    let own = ants_proto::Envelope::on_thread(
        "assistant-thread".parse().unwrap(),
        "dev-b".parse().unwrap(),
        "dev-a".parse().unwrap(),
        "assistant",
    );
    for envelope in [&human, &own] {
        client.publish(envelope.subject(), serde_json::to_vec(envelope).unwrap().into()).await.unwrap();
    }
    client.flush().await.unwrap();
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["items"][0]["thread"], "human-thread");
    assert_eq!(
        f.signed("GET", &path, &assistant_jwt, &assistant, b"").await.2["items"][0]["thread"],
        "assistant-thread"
    );
    let forged = ants_proto::Envelope::on_thread(
        "forged-thread".parse().unwrap(),
        "bob".parse().unwrap(),
        "dev-a".parse().unwrap(),
        "forged",
    );
    client.publish(human.subject(), serde_json::to_vec(&forged).unwrap().into()).await.unwrap();
    let mut summary = human;
    summary.summary =
        Some(ants_proto::SummaryRequest::thread("forged-thread".parse().unwrap(), ants_proto::LogSeq::of_stream(1)));
    client.publish(summary.subject(), serde_json::to_vec(&summary).unwrap().into()).await.unwrap();
    client.flush().await.unwrap();
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["items"][0]["thread"], "human-thread");
}

#[tokio::test]
async fn assistant_standing_keeps_live_grants_and_stored_signer_refusals_are_not_caller_revocations() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let old = KeyPair::new_user();
    let old_jwt = f.jwt(&old, "alice", "human");
    let current = KeyPair::new_user();
    let current_jwt = f.jwt(&current, "alice", "human");
    let path = f.path("/assistants/alice");
    let (status, _, value) = f.signed("GET", &path, &current_jwt, &current, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["verified"], false);
    assert!(value["assistant"].is_null());
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some("dev-a".parse().unwrap()), Utc::now(), &old_jwt);
    grant.signature = BASE64URL_NOPAD.encode(&old.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    let mut consent =
        PreAllow::new("alice".parse().unwrap(), "dev-a".parse().unwrap(), Vec::new(), Utc::now(), &old_jwt);
    consent.signature = BASE64URL_NOPAD.encode(&old.sign(&consent.signed()).unwrap());
    put(&humans, &ants_proto::pre_allow_key(&"alice".parse().unwrap()), &consent).await;
    f.service
        .colony(&f.account.public_key())
        .unwrap()
        .revoke(ants_proto::DeviceRevocation {
            key: old.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let (status, headers, value) = f.signed("GET", &path, &current_jwt, &current, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.contains_key("etag"));
    assert_eq!(value["verified"], true);
    assert_eq!(value["assistant"], "dev-a");
    assert_eq!(value["signer_revoked"], true);
    assert!(value.get("refused").is_none());
    for path in [f.path("/humans/alice/assistant"), f.path("/humans/alice/assistant/pre-allow")] {
        let (status, headers, value) = f.signed("GET", &path, &current_jwt, &current, b"").await;
        assert_eq!(status, StatusCode::CONFLICT, "{value}");
        assert_eq!(value["code"], "refused");
        assert_eq!(value["detail"], "the signing key is revoked");
        assert!(headers.contains_key("etag"));
    }
    let path = f.path("/humans/alice/assistant/pre-allow");
    let (status, _, value) = f.signed("GET", &path, &old_jwt, &old, b"").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(value["code"], "revoked");
    let (_, _, value) = request(&f, "PUT", &path, &current_jwt, &current, &consent, (Uuid::now_v7(), None)).await;
    assert_eq!(value["code"], "refused");
}

#[tokio::test]
async fn assistant_held_decisions_and_orders_are_filtered_and_can_be_confirmed() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let devices = js.create_key_value(ants_daemon::hub::devices_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-a", "assistant");
    let now = Utc::now();
    let mut grant = signed_grant(&key, &jwt, "dev-a", now);
    put(&humans, &grant.key(), &grant).await;
    put(
        &devices,
        &ants_proto::assistant_record_key(&"dev-a".parse().unwrap()),
        &ants_proto::AssistantRecord { jwt: assistant_jwt.clone() },
    )
    .await;
    let tool = ants_proto::ToolCall { kind: "execute".into(), title: "test".into(), ..Default::default() };
    let approval = ants_proto::ApprovalRequest::new(
        "worker".parse().unwrap(),
        "thread".parse().unwrap(),
        tool,
        vec![ants_proto::Verdict::AllowOnce],
        std::time::Duration::from_secs(120),
    );
    client.publish(approval.subject(), serde_json::to_vec(&approval).unwrap().into()).await.unwrap();
    let envelope = ants_proto::Envelope::decision(
        "thread".parse().unwrap(),
        "dev-a".parse().unwrap(),
        approval.decide(ants_proto::Verdict::AllowOnce).on_behalf(Some("alice".parse().unwrap())),
    );
    client.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap();
    let order = ants_proto::AdminOrder {
        id: Uuid::now_v7(),
        admin: "dev-a".parse().unwrap(),
        on_behalf_of: Some("alice".parse().unwrap()),
        machine: "mini".parse().unwrap(),
        ant: "worker".parse().unwrap(),
        op: ants_proto::AdminOp::Pause,
        sent_at: now,
        credentials: String::new(),
        signature: String::new(),
    };
    put(
        &machines,
        &ants_proto::held_orders_key(&order.machine),
        &json!({"orders":[{"order":order,"signer":assistant.public_key()}]}),
    )
    .await;
    client.flush().await.unwrap();
    let held = f.path("/humans/alice/assistant/held");
    let (status, _, value) = f.signed("GET", &held, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["orders"].as_array().unwrap().len(), 1);
    assert_eq!(value["decisions"].as_array().unwrap().len(), 1);
    let act = ants_proto::Act::Decision {
        ant: approval.ant.clone(),
        request_id: approval.id,
        verdict: ants_proto::Verdict::AllowOnce,
    };
    let mut consent = Confirmations::new(
        "alice".parse().unwrap(),
        vec![ants_proto::ConfirmedAct {
            assistant: "dev-a".parse().unwrap(),
            act,
            answer: ants_proto::ActAnswer::Deny,
            until: approval.expires_at,
        }],
        now + chrono::Duration::seconds(1),
        jwt.clone(),
    );
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    let path = f.path("/humans/alice/assistant/confirmations");
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &held, &jwt, &key, b"").await.2["decisions"], json!([]));
    let order_act = ants_proto::Act::Order { machine: order.machine.clone(), ant: order.ant.clone(), id: order.id };
    consent.acts.push(ants_proto::ConfirmedAct {
        assistant: "dev-a".parse().unwrap(),
        act: order_act,
        answer: ants_proto::ActAnswer::Confirm,
        until: order.sent_at + ants_proto::ORDER_HOLD,
    });
    consent.issued_at = now + chrono::Duration::milliseconds(1500);
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &held, &jwt, &key, b"").await.2["orders"], json!([]));
    let grant_path = f.path("/humans/alice/assistant");
    grant.assistant = Some("dev-b".parse().unwrap());
    grant.issued_at = now + chrono::Duration::seconds(2);
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &grant_path, &jwt, &key, &grant, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    consent.issued_at = now + chrono::Duration::seconds(3);
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["acts"][0]["assistant"], "dev-a");
}

#[tokio::test]
async fn assistant_latest_decision_replaces_older_ones_before_consent() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let devices = js.create_key_value(ants_daemon::hub::devices_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-a", "assistant");
    let now = Utc::now();
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some("dev-a".parse().unwrap()), now, jwt.clone());
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    put(
        &devices,
        &ants_proto::assistant_record_key(&"dev-a".parse().unwrap()),
        &ants_proto::AssistantRecord { jwt: assistant_jwt },
    )
    .await;
    let tool = ants_proto::ToolCall { kind: "execute".into(), title: "test".into(), ..Default::default() };
    let approval = ants_proto::ApprovalRequest::new(
        "worker".parse().unwrap(),
        "thread".parse().unwrap(),
        tool,
        vec![ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject],
        std::time::Duration::from_secs(120),
    );
    client.publish(approval.subject(), serde_json::to_vec(&approval).unwrap().into()).await.unwrap();
    let act = |verdict| ants_proto::Act::Decision { ant: approval.ant.clone(), request_id: approval.id, verdict };
    for verdict in [ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject] {
        let envelope = ants_proto::Envelope::decision(
            "thread".parse().unwrap(),
            "dev-a".parse().unwrap(),
            approval.decide(verdict).on_behalf(Some("alice".parse().unwrap())),
        );
        client.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap();
    }
    client.flush().await.unwrap();
    let held = f.path("/humans/alice/assistant/held");
    assert_eq!(
        f.signed("GET", &held, &jwt, &key, b"").await.2["decisions"][0]["act"],
        json!(act(ants_proto::Verdict::Reject))
    );
    let confirmations = f.path("/humans/alice/assistant/confirmations");
    let mut consent = Confirmations::new(
        "alice".parse().unwrap(),
        vec![ants_proto::ConfirmedAct {
            assistant: "dev-a".parse().unwrap(),
            act: act(ants_proto::Verdict::Reject),
            answer: ants_proto::ActAnswer::Deny,
            until: approval.expires_at,
        }],
        now + chrono::Duration::seconds(1),
        jwt.clone(),
    );
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    assert_eq!(
        request(&f, "PUT", &confirmations, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.0,
        StatusCode::OK
    );
    assert_eq!(f.signed("GET", &held, &jwt, &key, b"").await.2["decisions"], json!([]));
    consent.acts[0].act = act(ants_proto::Verdict::AllowOnce);
    consent.issued_at = now + chrono::Duration::seconds(2);
    consent.signature = BASE64URL_NOPAD.encode(&key.sign(&consent.signed()).unwrap());
    assert_eq!(
        request(&f, "PUT", &confirmations, &jwt, &key, &consent, (Uuid::now_v7(), None)).await.2["code"],
        "refused"
    );
}

#[tokio::test]
async fn assistant_held_excludes_requests_settled_by_the_requesters_chain() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let devices = js.create_key_value(ants_daemon::hub::devices_config()).await.unwrap();
    let colony =
        js.create_key_value(ants_daemon::hub::colony_config(std::time::Duration::from_secs(600))).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-a", "assistant");
    let now = Utc::now();
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some("dev-a".parse().unwrap()), now, jwt.clone());
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    put(
        &devices,
        &ants_proto::assistant_record_key(&"dev-a".parse().unwrap()),
        &ants_proto::AssistantRecord { jwt: assistant_jwt },
    )
    .await;
    let entry = ants_proto::ColonyEntry {
        ant: "worker".parse().unwrap(),
        machine: "mini".into(),
        instance: "test".into(),
        harness: "test".into(),
        agent: None,
        capabilities: vec![],
        whoami: None,
        profile: None,
        sense_unkept: None,
        workdir: None,
        started_at: now,
        heartbeat_at: now,
        activity: ants_proto::Activity::Idle,
        handling: 0,
        harnesses: 0,
        escalate_to: vec!["lead".parse().unwrap()],
        turn_budget: ants_proto::DEFAULT_TURN_BUDGET,
        sage: None,
        version: "test".into(),
        perms: ants_proto::PERMISSIONS_VERSION,
        signed_out: None,
        limited: None,
        failing: None,
        unserved: None,
        accepting: None,
        stopping: None,
        refusing_since: None,
        silent: None,
        fallback: None,
        spend_cap: None,
        memory_low: None,
        max_held: None,
        dispatch: None,
        model: None,
        paused: None,
        drift: Vec::new(),
        mcp: false,
        wake_telemetry: None,
    };
    put(&colony, "worker", &entry).await;
    let tool = ants_proto::ToolCall { kind: "execute".into(), title: "test".into(), ..Default::default() };
    let approval = ants_proto::ApprovalRequest::new(
        "worker".parse().unwrap(),
        "thread".parse().unwrap(),
        tool,
        vec![ants_proto::Verdict::Reject],
        std::time::Duration::from_secs(120),
    );
    client.publish(approval.subject(), serde_json::to_vec(&approval).unwrap().into()).await.unwrap();
    for (from, verdict, human) in [
        ("dev-a", ants_proto::Verdict::Reject, Some("alice".parse().unwrap())),
        ("lead", ants_proto::Verdict::Reject, None),
    ] {
        let envelope = ants_proto::Envelope::decision(
            "thread".parse().unwrap(),
            from.parse().unwrap(),
            approval.decide(verdict).on_behalf(human),
        );
        client.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap();
    }
    client.flush().await.unwrap();
    let held = f.path("/humans/alice/assistant/held");
    assert_eq!(f.signed("GET", &held, &jwt, &key, b"").await.2["decisions"], json!([]));
}

#[tokio::test]
async fn assistant_pre_allow_rejects_rules_that_cover_nothing() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let now = Utc::now();
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some("dev-a".parse().unwrap()), now, jwt.clone());
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    let path = f.path("/humans/alice/assistant/pre-allow");
    for (index, rule) in ["*/launch", "*/order:retire", "*/order:"].into_iter().enumerate() {
        let mut rules = PreAllow::new(
            "alice".parse().unwrap(),
            "dev-a".parse().unwrap(),
            vec![rule.into()],
            now + chrono::Duration::seconds(i64::try_from(index).unwrap()),
            jwt.clone(),
        );
        rules.signature = BASE64URL_NOPAD.encode(&key.sign(&rules.signed()).unwrap());
        assert_eq!(
            request(&f, "PUT", &path, &jwt, &key, &rules, (Uuid::now_v7(), None)).await.2["code"],
            "invalid_request",
            "{rule}"
        );
    }
    let mut rules = PreAllow::new(
        "alice".parse().unwrap(),
        "dev-a".parse().unwrap(),
        vec!["*/order:pause".into(), "*/execute:cargo test*".into()],
        now,
        jwt.clone(),
    );
    rules.signature = BASE64URL_NOPAD.encode(&key.sign(&rules.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &rules, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
}

#[tokio::test]
async fn assistant_writes_replace_malformed_and_unverified_prior_records() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let now = Utc::now();
    let mut grant = AssistantGrant::new("alice".parse().unwrap(), Some("dev-a".parse().unwrap()), now, jwt.clone());
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    let path = f.path("/humans/alice/assistant/pre-allow");
    put(&humans, &ants_proto::pre_allow_key(&"alice".parse().unwrap()), &json!({"bad":true})).await;
    let mut rules =
        PreAllow::new("alice".parse().unwrap(), "dev-a".parse().unwrap(), vec!["*/fetch".into()], now, jwt.clone());
    rules.signature = BASE64URL_NOPAD.encode(&key.sign(&rules.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &rules, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    rules.issued_at = now + chrono::Duration::minutes(10);
    rules.signature = BASE64URL_NOPAD.encode(&key.sign(&rules.signed()).unwrap());
    put(&humans, &ants_proto::pre_allow_key(&"alice".parse().unwrap()), &rules).await;
    rules.issued_at = now;
    rules.signature = BASE64URL_NOPAD.encode(&key.sign(&rules.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &rules, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    let path = f.path("/humans/alice/assistant");
    grant.issued_at = now + chrono::Duration::minutes(10);
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    put(&humans, &grant.key(), &grant).await;
    grant.issued_at = now;
    grant.assistant = None;
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &grant, (Uuid::now_v7(), None)).await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2.get("assistant"), None);
}
