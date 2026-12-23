//! Public move listing and avatar mutations against JetStream storage and real signed service requests.

use super::*;

fn order(ant: &str, from: &str, to: &str) -> ants_proto::AdminOrder {
    ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        from.parse().unwrap(),
        ant.parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: to.parse().unwrap(),
            settings: Default::default(),
            check: false,
            ignore_missing: false,
        },
        "credential",
    )
}

fn record(order: &ants_proto::AdminOrder, machine: &str, step: ants_proto::MoveStep) -> ants_proto::MoveRecord {
    let mut record = ants_proto::MoveRecord::new(order.clone(), machine.parse().unwrap());
    record.step = step;
    record
}

#[tokio::test]
async fn public_moves_merge_active_sides_and_never_expose_private_orders() {
    use ants_proto::MoveStep::{Adopting, Done, Failed, Fetching};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let kv = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let colony =
        js.create_key_value(ants_daemon::hub::colony_config(std::time::Duration::from_secs(600))).await.unwrap();
    put(&colony, "moves", &ants_test_support::colony_entry("moves", "m1")).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/ants/moves");
    let alias = f.path("/moves");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2, json!({"items":[]}));
    assert_eq!(f.signed("GET", &alias, &jwt, &key, b"").await.2, json!({"items":[]}));
    assert_eq!(f.signed("GET", &format!("{path}?name=moves"), &jwt, &key, b"").await.2["ant"], "moves");
    assert_eq!(f.signed("GET", &format!("{path}?name=other"), &jwt, &key, b"").await.2["code"], "invalid_request");
    let active = order("dev-a", "m1", "m2");
    let ended = order("dev-b", "m1", "m2");
    let foreign = order("dev-c", "m1", "m2");
    let mut source = record(&active, "m1", Fetching);
    source.error = Some("retrying".into());
    source.package = Some(ants_proto::MovePackage { size: 42, sha256: "private".into() });
    source.left_home = Some("/private/home".into());
    let mut target = record(&active, "m2", Adopting);
    target.started_at += chrono::Duration::seconds(2);
    target.updated_at += chrono::Duration::seconds(5);
    let mut foreign_record = record(&foreign, "m1", Fetching);
    foreign_record.machine = "other".parse().unwrap();
    put(&kv, "m1.moves", &ants_proto::Moves { moves: vec![source, record(&ended, "m1", Done), foreign_record] }).await;
    put(&kv, "m2.moves", &ants_proto::Moves { moves: vec![target, record(&ended, "m2", Failed)] }).await;
    put(&kv, "noise", &json!({"moves":[]})).await;
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (alias_status, alias_headers, alias_value) = f.signed("GET", &alias, &jwt, &key, b"").await;
    assert_eq!(alias_status, status);
    assert_eq!(alias_headers["content-type"], "application/json");
    assert_eq!(alias_value, value);
    let page: ants_proto::api::Page<ants_proto::Move> = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(page.items.len(), 1);
    let one = &page.items[0];
    assert_eq!(one.order, active.id);
    assert_eq!(one.ant, active.ant);
    assert_eq!(one.source.as_ref().unwrap().step, Fetching);
    assert_eq!(one.source.as_ref().unwrap().error.as_deref(), Some("retrying"));
    assert_eq!(one.target.as_ref().unwrap().step, Adopting);
    assert!(one.updated_at > one.started_at);
    assert!(value["items"][0].get("package").is_none());
    assert!(value["items"][0].get("credentials").is_none());
    assert!(value["items"][0]["source"].get("left_home").is_none());
    assert_eq!(f.signed("GET", &format!("{path}?limit=0"), &jwt, &key, b"").await.2["code"], "invalid_request");
    assert_eq!(f.signed("GET", &format!("{alias}?limit=0"), &jwt, &key, b"").await.2["code"], "invalid_request");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    assert_eq!(f.signed("GET", &path, &web_jwt, &web, b"").await.2["code"], "forbidden");
    assert_eq!(f.signed("GET", &alias, &web_jwt, &web, b"").await.2["code"], "forbidden");
}

#[tokio::test]
async fn public_avatar_mutations_are_stored_cas_and_human_only() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let kv = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let ant = "dev-a".parse().unwrap();
    let mut record = ants_proto::AntIdentity::new(ant, "id".into(), Utc::now());
    record.prompts = 42;
    record.sense = Some("01M9F6D0S7ETBSKHCA2EDMG153".parse().unwrap());
    put(&kv, "dev-a", &record).await;
    put(&kv, "foreign", &record).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/ants/dev-a/avatar");
    let (status, headers, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["prompts"], 42);
    let rev = headers["etag"].to_str().unwrap();
    assert!(rev.starts_with('"') && rev.ends_with('"'));
    assert!(rev.trim_matches('"').parse::<u64>().is_ok());
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    assert_eq!(f.signed("GET", &path, &web_jwt, &web, b"").await.0, StatusCode::OK);
    let mutation = json!({"seed":"chosen","color":" ReD "});
    assert_eq!(
        request(&f, "PUT", &path, &web_jwt, &web, &mutation, (Uuid::now_v7(), None)).await.2["code"],
        "forbidden"
    );
    for malformed in
        ["broken", "\"broken\"", "\"1", "1\"", "W/\"1\"", "\"\"", "*", "\"1\", \"2\"", "+1", "18446744073709551616"]
    {
        let (status, _, value) =
            request(&f, "PUT", &path, &jwt, &key, &mutation, (Uuid::now_v7(), Some(malformed))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{malformed}: {value}");
        assert_eq!(value["code"], "invalid_request", "{malformed}: {value}");
    }
    let (status, headers, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"].to_str().unwrap(), rev);
    assert_eq!(value.get("avatar"), None);
    for stale in ["\"9999\"", "9999"] {
        let (status, _, value) = request(&f, "PUT", &path, &jwt, &key, &mutation, (Uuid::now_v7(), Some(stale))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{stale}: {value}");
        assert_eq!(value["code"], "conflict", "{stale}: {value}");
    }
    let (status, headers, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"].to_str().unwrap(), rev);
    assert_eq!(value.get("avatar"), None);
    let (status, headers, value) = request(&f, "PUT", &path, &jwt, &key, &mutation, (Uuid::now_v7(), Some(rev))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let written = headers["etag"].to_str().unwrap();
    assert!(written.starts_with('"') && written.ends_with('"'));
    assert_ne!(written, rev);
    assert_eq!(value["avatar"], "chosen");
    assert_eq!(value["color"], "red");
    assert_eq!(value["prompts"], 42);
    assert_eq!(value["sense"], record.sense.as_ref().unwrap().as_str());
    let (status, headers, read) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"].to_str().unwrap(), written);
    assert_eq!(read, value);
    let stored = kv.guarded_get("dev-a").await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::AntIdentity>(&stored).unwrap().avatar.as_deref(), Some("chosen"));
    let retry = Uuid::now_v7();
    let reset = json!({"seed":null});
    let (status, _, value) =
        request(&f, "PUT", &path, &jwt, &key, &reset, (retry, Some(written.trim_matches('"')))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["color"], "red");
    assert!(value.get("avatar").is_none());
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &reset, (retry, Some(written))).await.2, value);
    let (status, _, value) =
        request(&f, "PUT", &path, &jwt, &key, &json!({"color":null}), (Uuid::now_v7(), None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(value.get("color").is_none());
    assert_eq!(value["prompts"], 42);
    for (body, code) in [(json!({}), "invalid_request"), (json!({"color":"bad"}), "invalid")] {
        assert_eq!(request(&f, "PUT", &path, &jwt, &key, &body, (Uuid::now_v7(), None)).await.2["code"], code);
    }
    assert_eq!(f.signed("GET", &f.path("/ants/absent/avatar"), &jwt, &key, b"").await.2["code"], "not_found");
    assert_eq!(f.signed("GET", &f.path("/ants/foreign/avatar"), &jwt, &key, b"").await.2["code"], "not_found");
    assert_eq!(
        request(&f, "PUT", &f.path("/ants/absent/avatar"), &jwt, &key, &reset, (Uuid::now_v7(), None)).await.2["code"],
        "not_found"
    );
    put(&kv, "dev-b", &ants_proto::AntIdentity::new("dev-b".parse().unwrap(), "b".into(), Utc::now())).await;
    assert_eq!(
        request(&f, "PUT", &f.path("/ants/dev-b/avatar"), &jwt, &key, &reset, (retry, None)).await.2["code"],
        "idempotency_conflict"
    );
}
