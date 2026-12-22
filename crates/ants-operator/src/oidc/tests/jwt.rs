//! Tests of the check of a provider's token: its signature against the published keys, its claims, and the cache of
//! the keys.

use super::*;
use crate::oidc::jwt::{Expect, Jwks, verify, verify_with};

const ISS: &str = "https://issuer.example";
const AUD: &str = "client-1";

fn expect(now: u64) -> Expect<'static> {
    Expect { issuers: &[ISS], audience: AUD, nonce: Some("n1"), require_exp: true, now }
}

fn jwk(key: &Key) -> crate::oidc::jwt::Jwk {
    serde_json::from_value(key.jwk("k1")).unwrap()
}

#[test]
fn es256_and_rs256_tokens_verify() {
    for key in [es_key(), rs_key()] {
        let token = key.token("k1", &claims(ISS, AUD, "n1", "user-1"));
        let got = verify_with(&jwk(&key), &token, &expect(NOW)).unwrap();
        assert_eq!(got["sub"], "user-1");
    }
}

#[test]
fn a_token_of_another_key_or_with_a_changed_payload_is_refused() {
    let (key, other) = (es_key(), es_key());
    let token = other.token("k1", &claims(ISS, AUD, "n1", "user-1"));
    assert!(verify_with(&jwk(&key), &token, &expect(NOW)).unwrap_err().to_string().contains("signature"));
    let good = key.token("k1", &claims(ISS, AUD, "n1", "user-1"));
    let mut parts: Vec<&str> = good.split('.').collect();
    let forged = BASE64URL_NOPAD.encode(claims(ISS, AUD, "n1", "admin").to_string().as_bytes());
    parts[1] = &forged;
    assert!(verify_with(&jwk(&key), &parts.join("."), &expect(NOW)).is_err());
}

#[test]
fn only_rs256_and_es256_are_taken_and_the_key_decides_which() {
    let key = es_key();
    let body = claims(ISS, AUD, "n1", "user-1");
    for alg in ["none", "HS256", "RS256", "ES384"] {
        let token = key.token_with(&json!({"alg": alg, "kid": "k1"}), &body);
        assert!(verify_with(&jwk(&key), &token, &expect(NOW)).is_err(), "{alg}");
    }
    let unsigned = format!(
        "{}.{}.",
        BASE64URL_NOPAD.encode(br#"{"alg":"none"}"#),
        BASE64URL_NOPAD.encode(body.to_string().as_bytes())
    );
    assert!(verify_with(&jwk(&key), &unsigned, &expect(NOW)).is_err());
    // A key that publishes `use: enc` or another `alg` does not verify.
    let mut enc = key.jwk("k1");
    enc["use"] = json!("enc");
    assert!(verify_with(&serde_json::from_value(enc).unwrap(), &key.token("k1", &body), &expect(NOW)).is_err());
}

#[test]
fn the_claims_are_held_to_what_is_expected() {
    let key = es_key();
    let check = |claims: &Value, at: u64| verify_with(&jwk(&key), &key.token("k1", claims), &expect(at));
    let good = claims(ISS, AUD, "n1", "u");
    check(&good, NOW).unwrap();
    // The skew allowed is a minute.
    check(&good, NOW + 3600 + 60).unwrap();
    assert!(check(&good, NOW + 3600 + 61).unwrap_err().to_string().contains("expired"));
    assert!(check(&claims("https://evil.example", AUD, "n1", "u"), NOW).unwrap_err().to_string().contains("issuer"));
    assert!(check(&claims(ISS, "other", "n1", "u"), NOW).unwrap_err().to_string().contains("client"));
    assert!(check(&claims(ISS, AUD, "n2", "u"), NOW).unwrap_err().to_string().contains("nonce"));
    let mut no_nonce = good.clone();
    no_nonce.as_object_mut().unwrap().remove("nonce");
    assert!(check(&no_nonce, NOW).is_err());
    let mut no_exp = good.clone();
    no_exp.as_object_mut().unwrap().remove("exp");
    assert!(check(&no_exp, NOW).unwrap_err().to_string().contains("no expiry"));
    let mut future = good.clone();
    future["iat"] = json!(NOW + 61);
    assert!(check(&future, NOW).unwrap_err().to_string().contains("future"));
    let mut later = good;
    later["nbf"] = json!(NOW + 61);
    assert!(check(&later, NOW).is_err());
}

#[test]
fn an_audience_list_holds_the_client_and_a_token_may_lack_expiry_where_it_is_not_required() {
    let key = es_key();
    let mut body = claims(ISS, AUD, "n1", "u");
    body["aud"] = json!(["someone-else", AUD]);
    assert!(verify_with(&jwk(&key), &key.token("k1", &body), &expect(NOW)).is_err());
    body["azp"] = json!(AUD);
    body.as_object_mut().unwrap().remove("exp");
    let relaxed = Expect { require_exp: false, nonce: None, ..expect(NOW) };
    verify_with(&jwk(&key), &key.token("k1", &body), &relaxed).unwrap();
    body["aud"] = json!(["someone-else"]);
    assert!(verify_with(&jwk(&key), &key.token("k1", &body), &relaxed).is_err());
}

#[test]
fn malformed_tokens_are_refused() {
    let key = es_key();
    let good = key.token("k1", &claims(ISS, AUD, "n1", "u"));
    for bad in ["", "a.b", "a.b.c.d", "!.!.!", &format!("{good}.x"), &"a".repeat(20_000)] {
        assert!(verify_with(&jwk(&key), bad, &expect(NOW)).is_err(), "{bad:.20}");
    }
}

/// A stub that publishes `keys` and counts the fetches.
async fn publishing(keys: Arc<Mutex<Vec<Value>>>) -> (String, Seen) {
    stub(move |_, _, _| (200, json!({"keys": *keys.lock().unwrap()}).to_string())).await
}

#[tokio::test]
async fn keys_are_fetched_once_cached_and_fetched_again_for_an_unknown_kid_after_the_cooldown() {
    let (k1, k2) = (es_key(), rs_key());
    let published = Arc::new(Mutex::new(vec![k1.jwk("k1")]));
    let (url, seen) = publishing(published.clone()).await;
    let jwks = Jwks::new(&url);
    let token = |key: &Key, kid: &str| key.token(kid, &claims(ISS, AUD, "n1", "u"));

    verify(&jwks, &token(&k1, "k1"), &expect(NOW)).await.unwrap();
    verify(&jwks, &token(&k1, "k1"), &expect(NOW + 10)).await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1, "a known kid is served from the cache");

    // The provider rotates in k2. Within the cooldown an unknown kid costs no fetch.
    published.lock().unwrap().push(k2.jwk("k2"));
    assert!(verify(&jwks, &token(&k2, "k2"), &expect(NOW + 20)).await.is_err());
    assert_eq!(seen.lock().unwrap().len(), 1);
    verify(&jwks, &token(&k2, "k2"), &expect(NOW + 61)).await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 2);

    // A made-up kid fetches at most once a minute.
    for at in [NOW + 62, NOW + 63] {
        assert!(verify(&jwks, &token(&k1, "made-up"), &expect(at)).await.is_err());
    }
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_key_the_provider_withdrew_stops_verifying_once_the_cache_is_old() {
    let key = es_key();
    let published = Arc::new(Mutex::new(vec![key.jwk("k1")]));
    let (url, seen) = publishing(published.clone()).await;
    let jwks = Jwks::new(&url);
    let token = key.token("k1", &claims(ISS, AUD, "n1", "u"));
    verify(&jwks, &token, &expect(NOW)).await.unwrap();
    published.lock().unwrap().clear();
    verify(&jwks, &token, &expect(NOW + 3600)).await.unwrap();
    let late = NOW + 6 * 3600;
    let mut late_claims = claims(ISS, AUD, "n1", "u");
    late_claims["exp"] = json!(late + 3600);
    let late_token = key.token("k1", &late_claims);
    assert!(verify(&jwks, &late_token, &expect(late)).await.is_err());
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn keys_in_hand_serve_while_the_provider_is_down_but_none_serves_a_first_check() {
    let key = es_key();
    let answers = Arc::new(Mutex::new(true));
    let (published, up) = (Arc::new(Mutex::new(vec![key.jwk("k1")])), answers.clone());
    let (url, _) = stub(move |_, _, _| {
        if *up.lock().unwrap() {
            (200, json!({"keys": *published.lock().unwrap()}).to_string())
        } else {
            (503, String::new())
        }
    })
    .await;
    let jwks = Jwks::new(&url);
    let token = |at: u64| key.token("k1", &json!({"iss": ISS, "aud": AUD, "nonce": "n1", "exp": at + 3600}));
    *answers.lock().unwrap() = false;
    let first = verify(&jwks, &token(NOW), &expect(NOW)).await.unwrap_err();
    assert!(first.to_string().contains("keys"), "{first}");
    *answers.lock().unwrap() = true;
    verify(&jwks, &token(NOW + 61), &expect(NOW + 61)).await.unwrap();
    *answers.lock().unwrap() = false;
    let late = NOW + 7 * 3600;
    verify(&jwks, &token(late), &expect(late)).await.unwrap();
}

#[test]
fn invalid_optional_claims_and_critical_headers_are_rejected() {
    let key = es_key();
    let good = claims(ISS, AUD, "n1", "u");
    let relaxed = Expect { require_exp: false, ..expect(NOW) };
    for (name, value) in [
        ("azp", json!("other")),
        ("aud", json!([AUD, 2])),
        ("iat", Value::Null),
        ("exp", json!("later")),
        ("nbf", json!(false)),
    ] {
        let mut body = good.clone();
        body[name] = value;
        assert!(verify_with(&jwk(&key), &key.token("k1", &body), &relaxed).is_err(), "{name}");
    }
    let header = json!({"alg":"ES256","kid":"k1","crit":["extra"],"extra":true});
    assert!(verify_with(&jwk(&key), &key.token_with(&header, &good), &relaxed).is_err());
    let mut missing = good;
    missing.as_object_mut().unwrap().remove("nonce");
    assert!(verify_with(&jwk(&key), &key.token("k1", &missing), &Expect { nonce: Some(""), ..relaxed }).is_err());
}

#[tokio::test]
async fn concurrent_misses_share_one_refresh_and_skip_encryption_keys() {
    let key = es_key();
    let mut enc = key.jwk("k1");
    enc["use"] = json!("enc");
    let (url, seen) = publishing(Arc::new(Mutex::new(vec![enc, key.jwk("k1")]))).await;
    let keys = Jwks::new(&url);
    let (first, second) = tokio::join!(keys.key("k1", NOW), keys.key("k1", NOW));
    for result in [first, second] {
        assert_ne!(result.unwrap().usage.as_deref(), Some("enc"));
    }
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_provider_times_out() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let keys = Jwks::new(&format!("http://{}/keys", listener.local_addr().unwrap()));
    let error = keys.key("k1", NOW).await.unwrap_err();
    assert!(format!("{error:#}").contains("provider request timed out"));
}
