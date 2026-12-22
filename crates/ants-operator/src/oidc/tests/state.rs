//! Tests of the signed state of a sign-in and of PKCE.

use super::*;
use crate::oidc::state::{Pkce, State, StateKey};
use crate::oidc::{Callback, Provider};

fn key() -> StateKey {
    StateKey::from_bytes(&[7; 32]).unwrap()
}

fn fresh() -> State {
    State::new(Provider::Google, "fresh:pair:A", Some("ABUS".to_owned()), NOW, 600).unwrap()
}

#[test]
fn a_signed_state_comes_back_as_it_was() {
    let (key, state) = (key(), fresh());
    let token = key.sign(&state).unwrap();
    assert_eq!(key.verify(&token, Provider::Google, NOW + 599).unwrap(), state);
    assert_ne!(state.id, fresh().id, "two sign-ins never share a state");
}

#[test]
fn purposes_round_trip_verbatim() {
    let key = key();
    for purpose in ["signin", "link", "invite:Ab_C-9", "recover", "fresh:delete-colony:ABUS", "register", " custom "] {
        let state = State::new(Provider::Google, purpose, None, NOW, 600).unwrap();
        let token = key.sign(&state).unwrap();
        assert_eq!(key.verify(&token, Provider::Google, NOW).unwrap().purpose, purpose);
    }
}

#[test]
fn an_empty_purpose_is_refused_even_with_a_valid_signature() {
    assert!(State::new(Provider::Google, "", None, NOW, 600).is_err());
    let (key, mut state) = (key(), fresh());
    state.purpose.clear();
    let token = key.sign(&state).unwrap();
    assert!(key.verify(&token, Provider::Google, NOW).unwrap_err().to_string().contains("empty purpose"));
}

#[test]
fn a_state_expires() {
    let (key, state) = (key(), fresh());
    let token = key.sign(&state).unwrap();
    assert!(key.verify(&token, Provider::Google, NOW + 600).unwrap_err().to_string().contains("expired"));
}

#[test]
fn a_state_of_another_provider_is_refused() {
    let (key, state) = (key(), fresh());
    let token = key.sign(&state).unwrap();
    assert!(key.verify(&token, Provider::Github, NOW).unwrap_err().to_string().contains("not of github"));
}

#[test]
fn a_tampered_or_foreign_state_is_refused() {
    let (key, state) = (key(), fresh());
    let token = key.sign(&state).unwrap();
    let (body, tag) = token.split_once('.').unwrap();
    let mut other = state;
    other.purpose = "fresh:pair:a".to_owned();
    let forged = format!("{}.{tag}", data_encoding::BASE64URL_NOPAD.encode(&serde_json::to_vec(&other).unwrap()));
    for bad in [forged, format!("{body}.AAAA"), body.to_owned(), String::new(), format!("{token}.x")] {
        assert!(key.verify(&bad, Provider::Google, NOW).is_err(), "{bad}");
    }
    let foreign = StateKey::from_bytes(&[8; 32]).unwrap();
    assert!(foreign.verify(&token, Provider::Google, NOW).is_err());
}

#[test]
fn a_short_state_key_is_refused() {
    assert!(StateKey::from_bytes(&[1; 31]).is_err());
}

#[test]
fn pkce_challenge_is_the_s256_of_the_verifier() {
    // RFC 7636, appendix B.
    let pkce = Pkce::from_verifier("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk".to_owned());
    assert_eq!(pkce.challenge, "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
    let (a, b) = (Pkce::generate().unwrap(), Pkce::generate().unwrap());
    assert_ne!(a.verifier, b.verifier);
    assert!(a.verifier.len() >= 43, "RFC 7636 wants 43 characters or more");
}

#[test]
fn a_callback_is_read_from_a_query_or_a_form_body() {
    let want = Callback { code: "c o+de".to_owned(), state: "a.b".to_owned() };
    assert_eq!(Callback::parse("state=a.b&code=c%20o%2Bde&scope=openid").unwrap(), want);
    // Apple's form_post carries a `user` JSON on a first sign-in, which is of no use here.
    assert_eq!(Callback::parse("code=c+o%2Bde&user=%7B%7D&state=a.b").unwrap(), want);
    let refused = Callback::parse("error=access_denied&state=a.b&error_description=nope").unwrap_err();
    assert!(refused.to_string().contains("access_denied"), "{refused}");
    for bad in ["", "code=x", "state=y", "code=&state=y"] {
        assert!(Callback::parse(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_provider_is_named_by_its_lowercase_name() {
    for provider in [Provider::Google, Provider::Apple, Provider::Github] {
        assert_eq!(Provider::parse(provider.as_str()).unwrap(), provider);
    }
    assert!(Provider::parse("Google").is_err());
    assert!(Provider::parse("gitlab").is_err());
}

#[test]
fn the_clock_reads_the_epoch() {
    assert!(crate::oidc::now() > 1_700_000_000);
}
