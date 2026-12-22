//! Tests of the OpenID Connect sign-in of Google and Apple against a stub provider: the redirect, the exchange of the
//! code, and what an ID token must be to be accepted.

use super::*;
use crate::oidc::openid::Oidc;
use crate::oidc::state::Pkce;
use crate::oidc::{Link, Provider};

const ISS: &str = "https://accounts.google.com";
const REDIRECT: &str = "https://app.example/auth/google/callback";

/// A Google whose endpoints are the stub's at `url`.
fn google(url: &str, with_email: bool) -> Oidc {
    Oidc::google("client-1", "s3cret".to_owned(), REDIRECT, with_email).at(
        &format!("{url}/authorize"),
        &format!("{url}/token"),
        &format!("{url}/keys"),
        ISS,
    )
}

/// A provider publishing `key` as `k1` and answering the token request with the ID token `id_token`.
async fn provider(key: &Key, id_token: Option<String>) -> (String, Seen) {
    let keys = json!({"keys": [key.jwk("k1")]}).to_string();
    stub(move |what, _, _| match what {
        "GET /keys" => (200, keys.clone()),
        "POST /token" => match &id_token {
            Some(id_token) => (200, json!({"access_token": "at", "id_token": id_token}).to_string()),
            None => (200, json!({"access_token": "at"}).to_string()),
        },
        _ => (404, String::new()),
    })
    .await
}

#[test]
fn the_authorization_url_carries_pkce_state_and_nonce() {
    let pkce = Pkce::from_verifier("v".repeat(43));
    let url = google("https://idp.example", false).authorization_url("st.ate", &pkce, "no nce");
    let (base, query) = url.split_once('?').unwrap();
    assert_eq!(base, "https://idp.example/authorize");
    for (name, want) in [
        ("response_type", "code"),
        ("client_id", "client-1"),
        ("redirect_uri", REDIRECT),
        ("scope", "openid"),
        ("state", "st.ate"),
        ("nonce", "no nce"),
        ("code_challenge", pkce.challenge.as_str()),
        ("code_challenge_method", "S256"),
    ] {
        assert_eq!(field(query, name).as_deref(), Some(want), "{name} in {query}");
    }
    assert_eq!(field(query, "response_mode"), None);
    assert_eq!(google("https://idp.example", false).provider(), Provider::Google);
    assert!(!url.contains("s3cret"));
    let with_email = google("https://idp.example", true).authorization_url("s", &pkce, "n");
    assert_eq!(field(with_email.split_once('?').unwrap().1, "scope").as_deref(), Some("openid email"));
}

#[tokio::test]
async fn google_signs_a_person_in_by_the_subject() {
    let key = rs_key();
    let id_token = key.token("k1", &claims(ISS, "client-1", "n1", "1234567890"));
    let (url, seen) = provider(&key, Some(id_token)).await;
    let identity = google(&url, false).identity("the-code", "the-verifier", "n1", NOW).await.unwrap();
    assert_eq!(identity.provider, Provider::Google);
    assert_eq!(identity.link.key(), (ISS, "1234567890"));
    assert_eq!((identity.email, identity.hosted_domain, identity.hint), (None, None, None));

    let seen = seen.lock().unwrap();
    let (_, auth, body) = seen.iter().find(|(what, ..)| what == "POST /token").unwrap();
    assert_eq!(*auth, None);
    for (name, want) in [
        ("grant_type", "authorization_code"),
        ("code", "the-code"),
        ("code_verifier", "the-verifier"),
        ("redirect_uri", REDIRECT),
        ("client_id", "client-1"),
        ("client_secret", "s3cret"),
    ] {
        assert_eq!(field(body, name).as_deref(), Some(want), "{name} in {body}");
    }
}

#[tokio::test]
async fn the_same_subject_from_another_issuer_is_another_link() {
    const OTHER: &str = "https://sso.acme.example";
    let key = es_key();
    let (google_url, _) = provider(&key, Some(key.token("k1", &claims(ISS, "client-1", "n1", "42")))).await;
    let (other_url, _) = provider(&key, Some(key.token("k1", &claims(OTHER, "client-1", "n1", "42")))).await;
    let other = Oidc::google("client-1", "s3cret".to_owned(), REDIRECT, false).at(
        &format!("{other_url}/authorize"),
        &format!("{other_url}/token"),
        &format!("{other_url}/keys"),
        OTHER,
    );
    let from_google = google(&google_url, false).identity("c", "v", "n1", NOW).await.unwrap();
    let from_other = other.identity("c", "v", "n1", NOW).await.unwrap();
    assert_eq!(from_google.link, Link::Oidc { issuer: ISS.to_owned(), subject: "42".to_owned() });
    assert_eq!(from_other.link, Link::Oidc { issuer: OTHER.to_owned(), subject: "42".to_owned() });
    assert_ne!(from_google.link.key(), from_other.link.key());
    // The other issuer's token does not pass as Google's.
    let (url, _) = provider(&key, Some(key.token("k1", &claims(OTHER, "client-1", "n1", "42")))).await;
    assert!(google(&url, false).identity("c", "v", "n1", NOW).await.is_err());
}

#[test]
fn google_keys_its_links_by_its_canonical_issuer() {
    let google = Oidc::google("client-1", "s3cret".to_owned(), REDIRECT, false);
    assert_eq!(google.issuer(), "https://accounts.google.com");
}

#[tokio::test]
async fn an_email_is_read_only_where_asked_for_and_verified() {
    let key = es_key();
    let mut body = claims(ISS, "client-1", "n1", "42");
    body["email"] = json!("ann@acme.example");
    body["email_verified"] = json!(true);
    body["hd"] = json!("acme.example");
    let (url, _) = provider(&key, Some(key.token("k1", &body))).await;

    let hosted = google(&url, false).identity("c", "v", "n1", NOW).await.unwrap();
    assert_eq!((hosted.email, hosted.hosted_domain), (None, None), "a hosted sign-up keeps no email");

    let identity = google(&url, true).identity("c", "v", "n1", NOW).await.unwrap();
    assert_eq!(identity.email.as_deref(), Some("ann@acme.example"));
    assert_eq!(identity.hosted_domain.as_deref(), Some("acme.example"));

    for unverified in [json!(false), json!("false"), Value::Null] {
        body["email_verified"] = unverified;
        let (url, _) = provider(&key, Some(key.token("k1", &body))).await;
        let identity = google(&url, true).identity("c", "v", "n1", NOW).await.unwrap();
        assert_eq!((identity.email, identity.hosted_domain), (None, None));
    }
    body["email_verified"] = json!("true");
    let (url, _) = provider(&key, Some(key.token("k1", &body))).await;
    assert!(google(&url, true).identity("c", "v", "n1", NOW).await.unwrap().email.is_some(), "Apple writes a string");
}

#[tokio::test]
async fn a_token_that_is_not_for_this_sign_in_fails_it() {
    let key = es_key();
    let good = claims(ISS, "client-1", "n1", "42");
    let mut no_sub = good.clone();
    no_sub.as_object_mut().unwrap().remove("sub");
    let mut empty_sub = good.clone();
    empty_sub["sub"] = json!("");
    for (what, token, nonce) in [
        ("nonce", key.token("k1", &good), "n2"),
        ("audience", key.token("k1", &claims(ISS, "client-2", "n1", "42")), "n1"),
        ("issuer", key.token("k1", &claims("https://evil.example", "client-1", "n1", "42")), "n1"),
        ("no subject", key.token("k1", &no_sub), "n1"),
        ("empty subject", key.token("k1", &empty_sub), "n1"),
        ("other key", es_key().token("k1", &good), "n1"),
    ] {
        let (url, _) = provider(&key, Some(token)).await;
        assert!(google(&url, false).identity("c", "v", nonce, NOW).await.is_err(), "{what}");
    }
    let (url, _) = provider(&key, None).await;
    let error = google(&url, false).identity("c", "v", "n1", NOW).await.unwrap_err();
    assert!(error.to_string().contains("no ID token"), "{error}");
}

#[tokio::test]
async fn a_refused_code_fails_with_the_providers_error_and_nothing_secret() {
    let (url, _) =
        stub(|_, _, _| (400, json!({"error": "invalid_grant", "error_description": "s3cret"}).to_string())).await;
    let error = format!("{:#}", google(&url, false).identity("c", "v", "n1", NOW).await.unwrap_err());
    assert!(error.contains("invalid_grant") && !error.contains("s3cret"), "{error}");
    let (url, _) = stub(|_, _, _| (500, "<html>".to_owned())).await;
    assert!(google(&url, false).identity("c", "v", "n1", NOW).await.is_err());
}
