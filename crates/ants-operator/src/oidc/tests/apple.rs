//! Tests of what is Apple's alone: the ES256 client secret, the `form_post` sign-in and the server-to-server
//! notifications.

use super::*;
use crate::oidc::apple::{AppleKey, Event, verify_notification};
use crate::oidc::jwt::{Expect, Jwks, verify_with};
use crate::oidc::openid::{APPLE_ISSUER, Oidc};
use crate::oidc::state::Pkce;

const CLIENT: &str = "net.acme.ants.signin";
const TEAM: &str = "TEAM123456";

fn pem(der: &[u8]) -> String {
    let lines: Vec<String> =
        BASE64.encode(der).as_bytes().chunks(64).map(|c| String::from_utf8_lossy(c).into_owned()).collect();
    format!("-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n", lines.join("\n"))
}

/// The service's Sign in with Apple key, and the same key as the signing key of a test.
fn apple_key() -> (AppleKey, Key) {
    let der = es_pkcs8();
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &der, &SystemRandom::new()).unwrap();
    (AppleKey::from_pem(TEAM, "KEY1234567", CLIENT, &pem(&der)).unwrap(), Key::Es(pair))
}

#[test]
fn a_key_that_is_not_an_apple_p8_is_refused() {
    assert!(AppleKey::from_pem(TEAM, "K", CLIENT, "not pem").is_err());
    assert!(AppleKey::from_pem(TEAM, "K", CLIENT, &pem(b"not a key")).is_err());
}

#[test]
fn the_client_secret_is_a_five_minute_es256_jwt_of_the_team() {
    let (key, signer) = apple_key();
    let secret = key.client_secret(NOW).unwrap();
    let header: Value =
        serde_json::from_slice(&BASE64URL_NOPAD.decode(secret.split('.').next().unwrap().as_bytes()).unwrap()).unwrap();
    assert_eq!((header["alg"].as_str(), header["kid"].as_str()), (Some("ES256"), Some("KEY1234567")));
    let jwk = serde_json::from_value(signer.jwk("KEY1234567")).unwrap();
    let expect = Expect { issuers: &[TEAM], audience: APPLE_ISSUER, nonce: None, require_exp: true, now: NOW };
    let claims = verify_with(&jwk, &secret, &expect).unwrap();
    assert_eq!(claims["sub"], CLIENT);
    assert_eq!(claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(), 300);
    assert!(verify_with(&jwk, &secret, &Expect { now: NOW + 361, ..expect }).is_err());
}

#[tokio::test]
async fn apple_signs_a_person_in_by_form_post_with_its_client_secret() {
    let (key, signer) = apple_key();
    let apple = es_key();
    let keys = json!({"keys": [apple.jwk("a1")]}).to_string();
    let mut body = claims(APPLE_ISSUER, CLIENT, "n1", "001234.abcdef.0123");
    body["email_verified"] = json!(true);
    body["hd"] = json!("acme.example");
    let id_token = apple.token("a1", &body);
    let (url, seen) = stub(move |what, _, _| match what {
        "GET /keys" => (200, keys.clone()),
        "POST /token" => (200, json!({"id_token": id_token}).to_string()),
        _ => (404, String::new()),
    })
    .await;
    let oidc = Oidc::apple(key, "https://app.example/auth/apple/callback", true).at(
        &format!("{url}/authorize"),
        &format!("{url}/token"),
        &format!("{url}/keys"),
        APPLE_ISSUER,
    );
    assert_eq!(oidc.client_id(), CLIENT);

    let query = oidc.authorization_url("s", &Pkce::generate().unwrap(), "n1");
    let query = query.split_once('?').unwrap().1;
    assert_eq!(field(query, "response_mode").as_deref(), Some("form_post"));
    assert_eq!(field(query, "scope").as_deref(), Some("openid email"));
    // Without the email scope, the answer is a plain GET.
    let (bare, _) = apple_key();
    let bare = Oidc::apple(bare, "https://app.example/cb", false);
    let query = bare.authorization_url("s", &Pkce::generate().unwrap(), "n1");
    assert_eq!(field(query.split_once('?').unwrap().1, "response_mode"), None);

    let identity = oidc.identity("c", "v", "n1", NOW).await.unwrap();
    assert_eq!(identity.hosted_domain, None);
    assert_eq!(identity.provider, crate::oidc::Provider::Apple);
    assert_eq!(identity.link.key(), (APPLE_ISSUER, "001234.abcdef.0123"));
    let body = seen.lock().unwrap().iter().find(|(what, ..)| what == "POST /token").unwrap().2.clone();
    let secret = field(&body, "client_secret").unwrap();
    let jwk = serde_json::from_value(signer.jwk("KEY1234567")).unwrap();
    let expect = Expect { issuers: &[TEAM], audience: APPLE_ISSUER, nonce: None, require_exp: true, now: NOW };
    verify_with(&jwk, &secret, &expect).unwrap();
}

/// A stub publishing `key` as `a1`.
async fn apple_jwks(key: &Key) -> Jwks {
    let keys = json!({"keys": [key.jwk("a1")]}).to_string();
    let (url, _) = stub(move |_, _, _| (200, keys.clone())).await;
    Jwks::new(&url)
}

fn notification(key: &Key, aud: &str, events: &Value) -> Vec<u8> {
    // No `exp`: Apple's notifications carry none.
    let claims = json!({"iss": APPLE_ISSUER, "aud": aud, "iat": NOW, "jti": "evt-1", "events": events});
    json!({"payload": key.token("a1", &claims)}).to_string().into_bytes()
}

#[tokio::test]
async fn account_delete_and_consent_revoked_are_read_from_a_signed_notification() {
    let apple = es_key();
    let jwks = apple_jwks(&apple).await;
    for (kind, event) in [("account-delete", Event::AccountDelete), ("consent-revoked", Event::ConsentRevoked)] {
        let events = json!({"type": kind, "sub": "001.abc", "event_time": 1_599_000_000_000_u64}).to_string();
        // Apple writes `events` as a string holding JSON.
        let got = verify_notification(&jwks, CLIENT, &notification(&apple, CLIENT, &json!(events)), NOW).await.unwrap();
        assert_eq!(
            (got.link.key(), got.event, got.id.as_deref()),
            ((APPLE_ISSUER, "001.abc"), event.clone(), Some("evt-1"))
        );
        let events = json!({"type": kind, "sub": "001.abc"});
        let got = verify_notification(&jwks, CLIENT, &notification(&apple, CLIENT, &events), NOW).await.unwrap();
        assert_eq!(got.event, event);
    }
    let events = json!({"type": "email-disabled", "sub": "001.abc"});
    let got = verify_notification(&jwks, CLIENT, &notification(&apple, CLIENT, &events), NOW).await.unwrap();
    assert_eq!(got.event, Event::Other("email-disabled".to_owned()));
}

#[tokio::test]
async fn a_notification_not_from_apple_or_not_for_this_client_is_refused() {
    let apple = es_key();
    let jwks = apple_jwks(&apple).await;
    let events = json!({"type": "account-delete", "sub": "001.abc"});
    async fn check(jwks: &Jwks, body: Vec<u8>) -> anyhow::Result<crate::oidc::apple::Notification> {
        verify_notification(jwks, CLIENT, &body, NOW).await
    }
    assert!(check(&jwks, notification(&es_key(), CLIENT, &events)).await.is_err(), "another key");
    assert!(check(&jwks, notification(&apple, "other.client", &events)).await.is_err(), "another client");
    for bad in [&b"not json"[..], br#"{"payload": 7}"#, br#"{}"#, br#"{"payload": "a.b.c"}"#] {
        assert!(check(&jwks, bad.to_vec()).await.is_err());
    }
    for events in [json!({"sub": "x"}), json!({"type": "account-delete"}), json!("not json"), Value::Null] {
        assert!(check(&jwks, notification(&apple, CLIENT, &events)).await.is_err(), "{events}");
    }
    // Apple's own issuer is required.
    let claims = json!({"iss": "https://evil.example", "aud": CLIENT, "events": events});
    let body = json!({"payload": apple.token("a1", &claims)}).to_string().into_bytes();
    assert!(check(&jwks, body).await.is_err());
}
